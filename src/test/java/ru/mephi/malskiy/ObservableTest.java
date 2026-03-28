package ru.mephi.malskiy;

import org.junit.jupiter.api.Test;
import ru.mephi.malskiy.core.Observable;

import java.util.List;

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

}
