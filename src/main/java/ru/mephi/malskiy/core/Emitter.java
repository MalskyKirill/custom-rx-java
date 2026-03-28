package ru.mephi.malskiy.core;

public interface Emitter<T> { // отправитель событий потока
    void onNext(T item);
    void onError(Throwable t);
    void onComplete();
    boolean isDisposed();
}
