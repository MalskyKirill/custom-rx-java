package ru.mephi.malskiy;

import org.junit.jupiter.api.Test;
import ru.mephi.malskiy.scheduler.Scheduler;
import ru.mephi.malskiy.scheduler.SchedulersFabric;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

public class SchedulerTest {

    @Test
    void ioSchedulerShouldExecuteTask() throws InterruptedException { // проверка io-планировщик запускает переданную задачу.
        Scheduler scheduler = SchedulersFabric.io();
        CountDownLatch latch = new CountDownLatch(1);

        scheduler.execute(latch::countDown);

        assertTrue(latch.await(2, TimeUnit.SECONDS));
    }

    @Test
    void computationSchedulerShouldRunTasksInParallel() throws InterruptedException { // тест что Schedulers.computation() запускает две задачи одновременно
        Scheduler scheduler = SchedulersFabric.computation();

        CountDownLatch started = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(2);

        scheduler.execute(() -> {
            started.countDown();
            try {
                assertTrue(release.await(2, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail(e);
            } finally {
                finished.countDown();
            }
        });

        scheduler.execute(() -> {
            started.countDown();
            try {
                assertTrue(release.await(2, TimeUnit.SECONDS));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                fail(e);
            } finally {
                finished.countDown();
            }
        });

        assertTrue(started.await(2, TimeUnit.SECONDS));
        release.countDown();
        assertTrue(finished.await(2, TimeUnit.SECONDS));
    }

    @Test
    void singleSchedulerShouldExecuteTask() throws InterruptedException {
        Scheduler scheduler = SchedulersFabric.single();
        CountDownLatch latch = new CountDownLatch(1);

        scheduler.execute(latch::countDown);

        assertTrue(latch.await(2, TimeUnit.SECONDS));
    }

    @Test
    void singleSchedulerShouldUseSameThreadForAllTasks() throws InterruptedException { // тест что 3 задачи должны выполниться на одном и том же потоке
        Scheduler scheduler = SchedulersFabric.single();

        CountDownLatch latch = new CountDownLatch(3);
        Set<String> threadNames = ConcurrentHashMap.newKeySet();

        scheduler.execute(() -> {
            threadNames.add(Thread.currentThread().getName());
            latch.countDown();
        });

        scheduler.execute(() -> {
            threadNames.add(Thread.currentThread().getName());
            latch.countDown();
        });

        scheduler.execute(() -> {
            threadNames.add(Thread.currentThread().getName());
            latch.countDown();
        });

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertEquals(1, threadNames.size());
    }
}
