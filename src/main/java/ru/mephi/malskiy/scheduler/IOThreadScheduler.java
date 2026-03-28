package ru.mephi.malskiy.scheduler;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class IOThreadScheduler implements Scheduler { // планировщик для ввода/вывода
    private final ExecutorService service = Executors.newCachedThreadPool(); // создаем кешируемый пулл потоков

    @Override
    public void execute(Runnable task) {
        service.execute(task); // передаем задачку в пулл
    }

    @Override
    public void shutdown() {
        service.shutdown();
    }
}
