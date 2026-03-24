package ru.mephi.malskiy;

public interface Observer<T> { // получатель событий потока
    void onNext(T item); // очередной элемент
    void onError(Throwable t); // поток завершился с ошибкой
    void onComplete(); // успешное завершение потока
}
