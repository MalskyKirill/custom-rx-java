package ru.mephi.malskiy;

import ru.mephi.malskiy.core.Observer;

import java.util.ArrayList;
import java.util.List;

// обсервер для тестов
public class TestObserver<T> implements Observer<T> {

    private final List<T> receivedItems = new ArrayList<>();
    private Throwable error;
    private boolean completed;

    @Override
    public void onNext(T item) {
        receivedItems.add(item);
    }

    @Override
    public void onError(Throwable t) {
        this.error = t;
    }

    @Override
    public void onComplete() {
        this.completed = true;
    }

    public List<T> getReceivedItems() {
        return receivedItems;
    }

    public Throwable getError() {
        return error;
    }

    public boolean isCompleted() {
        return completed;
    }
}
