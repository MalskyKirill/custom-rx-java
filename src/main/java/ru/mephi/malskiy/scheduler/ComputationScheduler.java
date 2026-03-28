package ru.mephi.malskiy.scheduler;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class ComputationScheduler implements Scheduler{ // планировщик фиксированого числа потоков
    ExecutorService service = Executors.newFixedThreadPool(Runtime.getRuntime().availableProcessors()); // создаем экзекютор с кол-вом потоков по количеству проц ядер

    @Override
    public void execute(Runnable task) {
        service.execute(task);
    }

    @Override
    public void shutdown() {
        service.shutdown();
    }
}
