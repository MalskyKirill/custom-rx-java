package ru.mephi.malskiy.scheduler;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class SingleThreadScheduler implements Scheduler { // планировщик с одним потоком
    private final ExecutorService service = Executors.newSingleThreadExecutor(); // создаем экзекютор с одним потоком
    @Override
    public void execute(Runnable task) {
        service.execute(task);
    }

    @Override
    public void shutdown() {
        service.shutdown();
    }
}
