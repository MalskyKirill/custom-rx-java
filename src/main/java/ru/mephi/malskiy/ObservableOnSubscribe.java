package ru.mephi.malskiy;

public interface ObservableOnSubscribe<T> { // источник данных
    void subscribe(Emitter<T> emitter);
}
