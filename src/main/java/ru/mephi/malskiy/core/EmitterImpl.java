package ru.mephi.malskiy.core;

import java.util.concurrent.atomic.AtomicBoolean;

public class EmitterImpl<T> implements Emitter<T> {
    private final Observer<? super T> observer;
    private final Disposable disposable;
    private AtomicBoolean terminated = new AtomicBoolean(false);

    public EmitterImpl(Observer<? super T> observer, Disposable disposable) {
        this.observer = observer;
        this.disposable = disposable;
    }

    @Override
    public void onNext(T item) {
        if (terminated.get() || disposable.isDisposed()) { // если поток завершон или подписка отменена
            return; // ничего не делаем
        }

        observer.onNext(item); // передаем элемент подписчику
    }

    @Override
    public void onError(Throwable t) {
        if (disposable.isDisposed()) {
            return;
        }

        if (terminated.compareAndSet(false, true)) { // атомарно проверяем что поток не завершен
            observer.onError(t); // первый ызывает observer.onError(t), остальные не дойдут
        }

    }

    @Override
    public void onComplete() {
        if (disposable.isDisposed()) {
            return;
        }

        if (terminated.compareAndSet(false, true)) {
            observer.onComplete();
        }
    }

    @Override
    public boolean isDisposed() {
        return disposable.isDisposed(); // проверяем подписку
    }
}
