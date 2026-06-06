package rxjava.schedulers;

import rxjava.core.Disposable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;

final class ComputationScheduler extends Scheduler {
    
    private final ExecutorService executor;
    private final int parallelism;
    
    ComputationScheduler() {
        this.parallelism = Runtime.getRuntime().availableProcessors();
        this.executor = Executors.newFixedThreadPool(parallelism, runnable -> {
            Thread thread = new Thread(runnable, "RxJava-Computation");
            thread.setDaemon(true);
            return thread;
        });
    }
    
    @Override
    public Worker createWorker() {
        return new ComputationWorker(executor);
    }
    
    public int parallelism() {
        return parallelism;
    }
    
    private static final class ComputationWorker extends Worker {
        
        private final ExecutorService executor;
        private final ConcurrentLinkedQueue<Future<?>> tasks = new ConcurrentLinkedQueue<>();
        private final AtomicBoolean disposed = new AtomicBoolean(false);
        
        ComputationWorker(ExecutorService executor) {
            this.executor = executor;
        }
        
        @Override
        public Disposable schedule(Runnable runnable) {
            if (runnable == null) {
                throw new NullPointerException("Runnable cannot be null");
            }
            
            if (disposed.get()) {
                return DisposableHelper.DISPOSED;
            }
            
            ScheduledRunnable scheduledTask = new ScheduledRunnable(runnable);
            Future<?> future = executor.submit(scheduledTask);
            scheduledTask.setFuture(future);
            
            if (!disposed.get()) {
                tasks.offer(future);
            }
            
            return scheduledTask;
        }
        
        @Override
        public void dispose() {
            if (disposed.compareAndSet(false, true)) {
                Future<?> task;
                while ((task = tasks.poll()) != null) {
                    task.cancel(true);
                }
            }
        }
        
        @Override
        public boolean isDisposed() {
            return disposed.get();
        }
    }
    
    private static final class ScheduledRunnable implements Runnable, Disposable {
        
        private final Runnable runnable;
        private volatile Future<?> future;
        private final AtomicBoolean disposed = new AtomicBoolean(false);
        
        ScheduledRunnable(Runnable runnable) {
            this.runnable = runnable;
        }
        
        void setFuture(Future<?> future) {
            this.future = future;
        }
        
        @Override
        public void run() {
            if (disposed.get()) {
                return;
            }
            
            try {
                runnable.run();
            } catch (Throwable throwable) {
                System.err.println("Error in computation task: " + throwable.getMessage());
                throwable.printStackTrace();
            }
        }
        
        @Override
        public void dispose() {
            if (disposed.compareAndSet(false, true)) {
                Future<?> f = future;
                if (f != null) {
                    f.cancel(true);
                }
            }
        }
        
        @Override
        public boolean isDisposed() {
            return disposed.get();
        }
    }
}