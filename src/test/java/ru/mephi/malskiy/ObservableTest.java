package ru.mephi.malskiy;

import org.junit.jupiter.api.Test;
import ru.mephi.malskiy.core.Disposable;
import ru.mephi.malskiy.core.Observable;
import ru.mephi.malskiy.scheduler.SchedulersFabric;

import java.util.List;
import java.util.concurrent.CountDownLatch;

import static org.junit.jupiter.api.Assertions.*;

public class ObservableTest {

    @Test
    void shouldEmitItemsToObserver() { // проверка стандартной работы
        TestObserver<Integer> observer = new TestObserver<>();

        Observable<Integer> observable = Observable.create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onNext(3);
            emitter.onComplete();
        });

        observable.subscribe(observer);

        assertEquals(List.of(1, 2, 3), observer.getReceivedItems());
        assertTrue(observer.isCompleted());
        assertNull(observer.getError());
    }

    @Test
    void shouldCallOnErrorWhenSourceThrows() { // проверка ошибки
        TestObserver<Integer> observer = new TestObserver<>();

        Observable<Integer> observable = Observable.create(emitter -> {
            emitter.onNext(1);
            throw new RuntimeException("Сбой");
        });

        observable.subscribe(observer);

        assertEquals(List.of(1), observer.getReceivedItems());
        assertNotNull(observer.getError());
        assertEquals("Сбой", observer.getError().getMessage());
        assertFalse(observer.isCompleted());
    }

    @Test
    void shouldIgnoreEventsAfterComplete() { // после завершения потока все входящие игнорятся
        TestObserver<Integer> observer = new TestObserver<>();

        Observable<Integer> observable = Observable.create(emitter -> {
            emitter.onNext(1);
            emitter.onComplete();
            emitter.onNext(2);
            emitter.onError(new RuntimeException("Эта ошибка игнорится"));
        });

        observable.subscribe(observer);

        assertEquals(List.of(1), observer.getReceivedItems());
        assertTrue(observer.isCompleted());
        assertNull(observer.getError());
    }

    @Test
    void mapShouldTransformItems() { // тест мапера
        TestObserver<Integer> observer = new TestObserver<>();

        Observable<Integer> source = Observable.create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onNext(3);
            emitter.onComplete();
        });

        source
            .map(x -> x * 10)
            .subscribe(observer);

        assertEquals(List.of(10, 20, 30), observer.getReceivedItems());
        assertTrue(observer.isCompleted());
        assertNull(observer.getError());
    }

    @Test
    void filterShouldSkipUnwantedItems() { // тест фильтра
        TestObserver<Integer> observer = new TestObserver<>();

        Observable<Integer> source = Observable.create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onNext(3);
            emitter.onNext(4);
            emitter.onComplete();
        });

        source
            .filter(x -> x % 2 == 0)
            .subscribe(observer);

        assertEquals(List.of(2, 4), observer.getReceivedItems());
        assertTrue(observer.isCompleted());
        assertNull(observer.getError());
    }

    @Test
    void disposeBeforeSubscribeOnExecutionShouldSkipSource() throws InterruptedException { // отмена подписки до выполнения subscribeOn не должна запускать source
        TestObserver<Integer> observer = new TestObserver<>();
        CountDownLatch started = new CountDownLatch(1);

        Observable<Integer> source = Observable.create(emitter -> {
            started.countDown();
            emitter.onNext(1);
            emitter.onComplete();
        });

        Disposable disposable = source
            .subscribeOn(SchedulersFabric.single())
            .subscribe(observer);

        disposable.dispose();

        Thread.sleep(200);
        assertEquals(1L, started.getCount());
        assertTrue(observer.getReceivedItems().isEmpty());
        assertFalse(observer.isCompleted());
        assertNull(observer.getError());
    }

    @Test
    void disposableShouldReflectDisposedState() { // проверка состояния Disposable
        Observable<Integer> source = Observable.create(emitter -> emitter.onComplete());
        Disposable disposable = source.subscribe(new TestObserver<>());

        assertFalse(disposable.isDisposed());
        disposable.dispose();
        assertTrue(disposable.isDisposed());
    }

    @Test
    void mapShouldForwardMapperErrors() { // map должен передавать ошибки из mapper в onError
        TestObserver<Integer> observer = new TestObserver<>();

        Observable<Integer> source = Observable.create(emitter -> {
            emitter.onNext(1);
            emitter.onComplete();
        });

        source
            .<Integer>map(x -> {
                throw new IllegalStateException("Ошибка map");
            })
            .subscribe(observer);

        assertTrue(observer.getReceivedItems().isEmpty());
        assertNotNull(observer.getError());
        assertEquals("Ошибка map", observer.getError().getMessage());
        assertFalse(observer.isCompleted());
    }

    @Test
    void filterShouldForwardPredicateErrors() { // filter должен передавать ошибки из predicate в onError
        TestObserver<Integer> observer = new TestObserver<>();

        Observable<Integer> source = Observable.create(emitter -> {
            emitter.onNext(1);
            emitter.onComplete();
        });

        source
            .filter(x -> {
                throw new IllegalArgumentException("Ошибка filter");
            })
            .subscribe(observer);

        assertTrue(observer.getReceivedItems().isEmpty());
        assertNotNull(observer.getError());
        assertEquals("Ошибка filter", observer.getError().getMessage());
        assertFalse(observer.isCompleted());
    }

}
