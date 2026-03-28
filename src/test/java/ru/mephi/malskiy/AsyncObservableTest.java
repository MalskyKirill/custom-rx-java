package ru.mephi.malskiy;

import org.junit.jupiter.api.Test;
import ru.mephi.malskiy.core.Observable;
import ru.mephi.malskiy.core.Observer;
import ru.mephi.malskiy.scheduler.SchedulersFabric;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

public class AsyncObservableTest {

    @Test
    void subscribeOnShouldRunSourceInAnotherThread() throws InterruptedException { // тест subscribeOn(Schedulers.io()) переносит выполнение source на другой поток
        String testThreadName = Thread.currentThread().getName();

        AtomicReference<String> sourceThreadName = new AtomicReference<>();
        AtomicReference<String> observerThreadName = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);

        Observable<Integer> observable = Observable.create(emitter -> {
            sourceThreadName.set(Thread.currentThread().getName());
            emitter.onNext(1);
            emitter.onComplete();
        });

        observable
            .subscribeOn(SchedulersFabric.io())
            .subscribe(new Observer<Integer>() {
                @Override
                public void onNext(Integer item) {
                    observerThreadName.set(Thread.currentThread().getName());
                }

                @Override
                public void onError(Throwable t) {
                    fail("No error expected");
                }

                @Override
                public void onComplete() {
                    latch.countDown();
                }
            });

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertNotNull(sourceThreadName.get());
        assertNotEquals(testThreadName, sourceThreadName.get());
        assertNotNull(observerThreadName.get());
    }

    @Test
    void observeOnShouldMoveObserverCallbacksToSchedulerThread() throws InterruptedException { // тест observeOn(Schedulers.single()) переносит observer onNext, onComplete на поток планировщика
        String testThreadName = Thread.currentThread().getName();

        AtomicReference<String> sourceThreadName = new AtomicReference<>();
        AtomicReference<String> onNextThreadName = new AtomicReference<>();
        AtomicReference<String> onCompleteThreadName = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);

        Observable<Integer> observable = Observable.create(emitter -> {
            sourceThreadName.set(Thread.currentThread().getName());
            emitter.onNext(10);
            emitter.onComplete();
        });

        observable
            .observeOn(SchedulersFabric.single())
            .subscribe(new Observer<Integer>() {
                @Override
                public void onNext(Integer item) {
                    onNextThreadName.set(Thread.currentThread().getName());
                }

                @Override
                public void onError(Throwable t) {
                    fail("No error expected");
                }

                @Override
                public void onComplete() {
                    onCompleteThreadName.set(Thread.currentThread().getName());
                    latch.countDown();
                }
            });

        assertTrue(latch.await(2, TimeUnit.SECONDS));

        assertNotNull(sourceThreadName.get());
        assertNotNull(onNextThreadName.get());
        assertNotNull(onCompleteThreadName.get());

        assertEquals(testThreadName, sourceThreadName.get());
        assertNotEquals(testThreadName, onNextThreadName.get());
        assertNotEquals(testThreadName, onCompleteThreadName.get());
        assertEquals(onNextThreadName.get(), onCompleteThreadName.get());
    }

    @Test
    void observeOnSingleShouldPreserveOrder() throws InterruptedException { // тест что на single scheduler события идут последовательно
        CopyOnWriteArrayList<Integer> received = new CopyOnWriteArrayList<>();
        CountDownLatch latch = new CountDownLatch(1);

        Observable<Integer> observable = Observable.create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onNext(3);
            emitter.onComplete();
        });

        observable
            .observeOn(SchedulersFabric.single())
            .subscribe(new Observer<Integer>() {
                @Override
                public void onNext(Integer item) {
                    received.add(item);
                }

                @Override
                public void onError(Throwable t) {
                    fail("No error expected");
                }

                @Override
                public void onComplete() {
                    latch.countDown();
                }
            });

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertEquals(List.of(1, 2, 3), received);
    }

    @Test
    void subscribeOnShouldWorkWithMultipleItems() throws InterruptedException { // тест что subscribeOn корректно работает с несколькими элементами
        CopyOnWriteArrayList<Integer> received = new CopyOnWriteArrayList<>();
        CountDownLatch latch = new CountDownLatch(1);

        Observable<Integer> observable = Observable.create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onNext(3);
            emitter.onComplete();
        });

        observable
            .subscribeOn(SchedulersFabric.computation())
            .subscribe(new Observer<Integer>() {
                @Override
                public void onNext(Integer item) {
                    received.add(item);
                }

                @Override
                public void onError(Throwable t) {
                    fail("No error expected");
                }

                @Override
                public void onComplete() {
                    latch.countDown();
                }
            });

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertEquals(List.of(1, 2, 3), received);
    }
}
