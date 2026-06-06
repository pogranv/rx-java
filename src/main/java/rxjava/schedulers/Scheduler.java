package rxjava.schedulers;

import rxjava.core.Disposable;

public abstract class Scheduler {
    
    public Disposable scheduleDirect(Runnable runnable) {
        if (runnable == null) {
            throw new NullPointerException("Runnable cannot be null");
        }
        
        Worker worker = createWorker();
        return worker.schedule(runnable);
    }
    
    public abstract Worker createWorker();
    
    public abstract static class Worker implements Disposable {
        
        public abstract Disposable schedule(Runnable runnable);
        
        public Disposable schedule(Runnable runnable, long delay) {
            if (runnable == null) {
                throw new NullPointerException("Runnable cannot be null");
            }
            if (delay < 0) {
                throw new IllegalArgumentException("Delay cannot be negative");
            }
            
            return schedule(() -> {
                try {
                    if (delay > 0) {
                        Thread.sleep(delay);
                    }
                    runnable.run();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
        }
    }
}