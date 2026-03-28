package ru.mephi.malskiy.core;

public interface Disposable {
    void dispose(); // остановить подписку
    boolean isDisposed(); // проверить подписку
}
