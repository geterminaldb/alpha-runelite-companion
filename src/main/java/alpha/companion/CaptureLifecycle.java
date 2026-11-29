package alpha.companion;
import java.util.concurrent.*;
import java.util.function.Consumer;

/** Startup and close ownership do not depend on a queued client callback running. */
public final class CaptureLifecycle {
 public interface Factory { BoundedCapture open() throws Exception; }
 private BoundedCapture capture;private boolean enabled;private long generation;
 private CompletableFuture<Void> stopped=CompletableFuture.completedFuture(null);
 public synchronized CompletableFuture<Void> completion(){return stopped;}
 public synchronized boolean start(Factory factory,Consumer<Runnable> dispatch,Consumer<BoundedCapture> admitted){
  if(!stopped.isDone())return false;
  enabled=true;long epoch=++generation;CompletableFuture<Void> done=new CompletableFuture<>();stopped=done;
  ExecutorService setup=Executors.newSingleThreadExecutor();
  setup.execute(()->{BoundedCapture opened=null;try{
   opened=factory.open();final BoundedCapture ready=opened;
   synchronized(this){if(!enabled||epoch!=generation){finish(ready,done);return;}capture=ready;}
   dispatch.accept(()->{synchronized(this){if(enabled&&epoch==generation&&capture==ready)try{admitted.accept(ready);}catch(RuntimeException e){enabled=false;capture=null;ready.close().whenComplete((v,x)->done.completeExceptionally(e));}}});
  }catch(Exception e){synchronized(this){enabled=false;capture=null;}if(opened!=null){final BoundedCapture failed=opened;failed.close().whenComplete((v,x)->done.completeExceptionally(e));}else done.completeExceptionally(e);
  }finally{setup.shutdown();}});return true;
 }
 private static void finish(BoundedCapture c,CompletableFuture<Void> done){c.close().whenComplete((v,e)->{if(e==null)done.complete(null);else done.completeExceptionally(e);});}
 public synchronized CompletableFuture<Void> close(){enabled=false;if(capture!=null){BoundedCapture c=capture;capture=null;finish(c,stopped);}return stopped;}
}
