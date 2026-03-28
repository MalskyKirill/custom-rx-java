package ru.mephi.malskiy.scheduler;

public interface Scheduler { // интерфейс планировщика
    void execute(Runnable task);
    void shutdown();
}
