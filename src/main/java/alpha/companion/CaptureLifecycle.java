package alpha.companion;

import java.util.concurrent.*;
import java.util.function.Consumer;

/** Startup and close ownership do not depend on a queued client callback running. */
public final class CaptureLifecycle {
  public interface Factory {
    BoundedCapture open() throws Exception;
  }

  public interface AsyncFactory {
    CompletableFuture<BoundedCapture> open(ScheduledExecutorService setup) throws Exception;
  }

  private BoundedCapture capture;
  private boolean enabled;
  private long generation;
  private CompletableFuture<Void> stopped = CompletableFuture.completedFuture(null);

  public synchronized CompletableFuture<Void> completion() {
    return stopped.copy();
  }

  public synchronized boolean start(
      Factory factory, Consumer<Runnable> dispatch, Consumer<BoundedCapture> admitted) {
    return startLater(
        setup -> CompletableFuture.completedFuture(factory.open()), dispatch, admitted);
  }

  public synchronized boolean startLater(
      AsyncFactory factory, Consumer<Runnable> dispatch, Consumer<BoundedCapture> admitted) {
    if (!stopped.isDone()) return false;
    enabled = true;
    long epoch = ++generation;
    CompletableFuture<Void> done = new CompletableFuture<>();
    stopped = done;
    ScheduledExecutorService setup = Executors.newSingleThreadScheduledExecutor();
    setup.execute(
        () -> {
          CompletableFuture<BoundedCapture> opening;
          try {
            opening = factory.open(setup);
          } catch (Exception failure) {
            opening = CompletableFuture.failedFuture(failure);
          }
          opening.whenComplete(
              (ready, problem) -> {
                try {
                  if (problem != null) {
                    synchronized (this) {
                      enabled = false;
                      capture = null;
                    }
                    done.completeExceptionally(problem);
                    return;
                  }
                  synchronized (this) {
                    if (!enabled || epoch != generation) {
                      finish(ready, done);
                      return;
                    }
                    capture = ready;
                  }
                  dispatch.accept(
                      () -> {
                        synchronized (this) {
                          if (enabled && epoch == generation && capture == ready)
                            try {
                              admitted.accept(ready);
                            } catch (RuntimeException e) {
                              enabled = false;
                              capture = null;
                              ready.close().whenComplete((v, x) -> done.completeExceptionally(e));
                            }
                        }
                      });
                } catch (Exception e) {
                  synchronized (this) {
                    enabled = false;
                    capture = null;
                  }
                  if (ready != null) {
                    ready.close().whenComplete((v, x) -> done.completeExceptionally(e));
                  } else done.completeExceptionally(e);
                } finally {
                  setup.shutdown();
                }
              });
        });
    return true;
  }

  private static void finish(BoundedCapture c, CompletableFuture<Void> done) {
    c.close()
        .whenComplete(
            (v, e) -> {
              if (e == null) done.complete(null);
              else done.completeExceptionally(e);
            });
  }

  public synchronized CompletableFuture<Void> close() {
    enabled = false;
    if (capture != null) {
      BoundedCapture c = capture;
      capture = null;
      finish(c, stopped);
    }
    return stopped.copy();
  }
}
