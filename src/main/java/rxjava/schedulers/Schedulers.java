package rxjava.schedulers;

public final class Schedulers {
    
    private static final Scheduler IO_SCHEDULER = new IoScheduler();
    private static final Scheduler COMPUTATION_SCHEDULER = new ComputationScheduler();
    private static final Scheduler SINGLE_SCHEDULER = new SingleThreadScheduler();
    
    private Schedulers() {
        throw new AssertionError("No instances allowed");
    }
    
    public static Scheduler io() {
        return IO_SCHEDULER;
    }
    
    public static Scheduler computation() {
        return COMPUTATION_SCHEDULER;
    }
    
    public static Scheduler single() {
        return SINGLE_SCHEDULER;
    }
}