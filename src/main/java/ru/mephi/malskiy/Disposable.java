package ru.mephi.malskiy;

public interface Disposable {
    void dispose(); // остановить подписку
    boolean isDisposed(); // проверить подписку
}
