package alpha.companion;

import java.util.*;
import java.util.concurrent.*;

/** Immutable copied payloads only. No RuneLite calls or disk I/O from submit(). */
public final class BoundedCapture {
  private static final class Entry {
    final Map<String, Object> value;
    final long reserved;

    Entry(Map<String, Object> v, long r) {
      value = v;
      reserved = r;
    }
  }

  private final ArrayDeque<Entry> queue = new ArrayDeque<>();
  private final ScheduledExecutorService worker = Executors.newSingleThreadScheduledExecutor();
  private final int maxRecords;
  private final long maxBytes;
  private long reserved = 0;
  private final QueueStore store;
  private boolean closing = false;
  private ScheduledFuture<?> timer;
  private CompletableFuture<Void> completion;
  private final long graceMillis;
  public volatile String error = null, ackError = null;
  public volatile long attempted = 0, omitted = 0, durable = 0;
  public volatile long lastForceNanos = 0;
  public volatile Map<String, Object> storage = Collections.emptyMap();
  private volatile net.runelite.client.util.Filepath ackRoot;
  private volatile String dataset;
  private long reportedOmitted = 0;

  public BoundedCapture(QueueStore store, int maxRecords, long maxBytes) {
    this(store, maxRecords, maxBytes, true);
  }

  public BoundedCapture(QueueStore store, int maxRecords, long maxBytes, boolean schedule) {
    this(store, maxRecords, maxBytes, schedule, 1000, 7L * 86400000);
  }

  public BoundedCapture(
      QueueStore store,
      int maxRecords,
      long maxBytes,
      boolean schedule,
      long forceMillis,
      long graceMillis) {
    if (maxRecords <= 0
        || maxBytes <= 4096
        || forceMillis <= 0
        || forceMillis > 1000
        || graceMillis < 7L * 86400000) throw new IllegalArgumentException("LIMITS");
    this.store = store;
    this.maxRecords = maxRecords;
    this.maxBytes = maxBytes;
    this.graceMillis = graceMillis;
    if (schedule)
      timer = worker.scheduleWithFixedDelay(this::drain, 0, forceMillis, TimeUnit.MILLISECONDS);
  }

  @SuppressWarnings("unchecked")
  private static Object freeze(Object x) {
    if (x instanceof Map) {
      Map<String, Object> m = new TreeMap<>();
      ((Map<String, Object>) x).forEach((k, v) -> m.put(k, freeze(v)));
      return Collections.unmodifiableMap(m);
    }
    if (x instanceof List) {
      List<Object> a = new ArrayList<>();
      for (Object y : (List<?>) x) a.add(freeze(y));
      return Collections.unmodifiableList(a);
    }
    return x;
  }

  @SuppressWarnings("unchecked")
  public synchronized boolean submit(Map<String, Object> copied) {
    attempted++;
    long bound;
    try {
      bound = Canonical.reserve(copied);
    } catch (RuntimeException e) {
      omitted++;
      error = "SHAPE_LIMIT";
      return false;
    }
    if (closing
        || error != null
        || queue.size() >= maxRecords
        || bound > maxBytes - 4096 - reserved) {
      omitted++;
      return false;
    }
    queue.add(new Entry((Map<String, Object>) freeze(copied), bound));
    reserved += bound;
    return true;
  }

  public void bind(net.runelite.client.util.Filepath root, String dataset) {
    this.ackRoot = root;
    this.dataset = dataset;
  }
  // active is confined to worker. Timer and close requests coalesce while work is pending.
  private boolean active;
  private boolean finished;

  private void drain() {
    if (active || finished) return;
    active = true;
    CompletableFuture<Void> ack =
        ackRoot != null && dataset != null
            ? store.acknowledgeLater(worker, ackRoot, dataset, graceMillis)
            : CompletableFuture.completedFuture(null);
    ack.handle(
            (ignored, failure) -> {
              ackError = failure == null ? null : message(failure);
              storage = Collections.unmodifiableMap(store.storageStatus());
              appendNext(64);
              return (Void) null;
            })
        .exceptionally(this::failTurn);
  }

  private static String message(Throwable failure) {
    while (failure instanceof CompletionException && failure.getCause() != null)
      failure = failure.getCause();
    return failure.getMessage() != null ? failure.getMessage() : failure.toString();
  }

  private Void failTurn(Throwable failure) {
    error = message(failure);
    endTurn();
    return null;
  }

  private void appendNext(int remaining) {
    Entry entry;
    long missed;
    synchronized (this) {
      entry = queue.peek();
      missed = omitted - reportedOmitted;
    }
    if (remaining == 0 || entry == null || error != null) {
      endTurn();
      return;
    }
    if (missed > 0) {
      Map<String, Object> gap = new TreeMap<>(entry.value);
      gap.put("kind", "GAP");
      gap.put("coverage", "INCOMPLETE");
      Map<String, Object> payload = new TreeMap<>();
      payload.put("reason", "QUEUE_OMISSION");
      payload.put("attempts", Long.toString(missed));
      gap.put("payload", payload);
      store
          .appendLater(worker, gap)
          .thenAccept(
              r -> {
                reportedOmitted += missed;
                durable++;
                appendEntry(entry, remaining);
              })
          .exceptionally(this::failTurn);
    } else appendEntry(entry, remaining);
  }

  private void appendEntry(Entry entry, int remaining) {
    store
        .appendLater(worker, entry.value)
        .thenAccept(
            r -> {
              durable++;
              lastForceNanos = System.nanoTime();
              storage = Collections.unmodifiableMap(store.storageStatus());
              synchronized (this) {
                queue.remove();
                reserved -= entry.reserved;
              }
              appendNext(remaining - 1);
            })
        .exceptionally(this::failTurn);
  }

  private void endTurn() {
    active = false;
    synchronized (this) {
      if (!closing) return;
      if (depth() > 0 && error == null) {
        worker.execute(this::drain);
        return;
      }
      finished = true;
    }
    try {
      store.close();
      if (error == null) completion.complete(null);
      else completion.completeExceptionally(new IllegalStateException(error));
    } catch (Exception failure) {
      completion.completeExceptionally(failure);
    } finally {
      worker.shutdown();
    }
  }

  public synchronized int depth() {
    return queue.size();
  }

  public synchronized long reservationBytes() {
    return reserved;
  }

  public synchronized Map<String, Object> status() {
    Map<String, Object> s = new TreeMap<>();
    s.put("collection", closing ? "CLOSING" : error == null ? "AVAILABLE" : "CAPTURE_ERROR");
    s.put("attempted", Long.toString(attempted));
    s.put("durableThisProcess", Long.toString(durable));
    s.put("queued", Integer.toString(queue.size()));
    s.put("reservedEncodedUpperBound", Long.toString(reserved));
    s.put("omitted", Long.toString(omitted));
    s.put("captureError", error);
    s.put("ackError", ackError);
    s.put("alphaAcceptance", dataset == null ? "UNBOUND" : "SEPARATE_ACK_EVIDENCE_REQUIRED");
    s.put("analysis", "NOT_OBSERVED");
    s.put("storage", storage);
    s.put("lastForceMonotonicNanos", Long.toString(lastForceNanos));
    return s;
  }

  public synchronized CompletableFuture<Void> close() {
    if (closing) return completion.copy();
    closing = true;
    if (timer != null) timer.cancel(false);
    completion = new CompletableFuture<>();
    worker.execute(this::drain);
    return completion.copy();
  }
}
