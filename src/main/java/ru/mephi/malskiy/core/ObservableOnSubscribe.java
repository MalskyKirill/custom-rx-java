package ru.mephi.malskiy.core;

public interface ObservableOnSubscribe<T> { // источник данных
    void subscribe(Emitter<T> emitter);
}
