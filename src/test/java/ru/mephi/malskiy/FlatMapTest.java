package ru.mephi.malskiy;

import org.junit.jupiter.api.Test;
import ru.mephi.malskiy.core.Observable;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class FlatMapTest {

    @Test
    void flatMapShouldTransformItemsIntoInnerObservables() { // проверка flatMap
        TestObserver<Integer> observer = new TestObserver<>();

        Observable.<Integer>create(emitter -> {
                emitter.onNext(1);
                emitter.onNext(2);
                emitter.onNext(3);
                emitter.onComplete();
            })
            .flatMap(x -> Observable.<Integer>create(emitter -> {
                emitter.onNext(x);
                emitter.onNext(x * 10);
                emitter.onComplete();
            }))
            .subscribe(observer);

        assertEquals(List.of(1, 10, 2, 20, 3, 30), observer.getReceivedItems());
        assertNull(observer.getError());
        assertTrue(observer.isCompleted());
    }
}
