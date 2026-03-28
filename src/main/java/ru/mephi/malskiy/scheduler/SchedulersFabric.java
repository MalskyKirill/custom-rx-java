package ru.mephi.malskiy.scheduler;

public class SchedulersFabric { // фабрика планировщиков
    private static final Scheduler IO = new IOThreadScheduler();
    private static final Scheduler COMPUTATION = new ComputationScheduler();
    private static final Scheduler SINGLE = new SingleThreadScheduler();

    private SchedulersFabric() {
    }

    public static Scheduler io() {
        return IO;
    }

    public static Scheduler computation() {
        return COMPUTATION;
    }

    public static Scheduler single() {
        return SINGLE;
    }

    public static void shutdownAll() {
        IO.shutdown();
        COMPUTATION.shutdown();
        SINGLE.shutdown();
    }

}
