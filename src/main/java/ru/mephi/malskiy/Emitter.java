package ru.mephi.malskiy;

public interface Emitter<T> { // отправитель событий потока
    void onNext(T item);
    void onError(Throwable t);
    void onComplete();
    boolean isDisposed();
}
