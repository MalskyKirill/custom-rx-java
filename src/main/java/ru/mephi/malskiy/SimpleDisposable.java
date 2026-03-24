package ru.mephi.malskiy;

import java.util.concurrent.atomic.AtomicBoolean;

public class SimpleDisposable implements Disposable{
    private final AtomicBoolean isDisposed = new AtomicBoolean(false); // поддержали потокобезопасное состояние

    @Override
    public void dispose() {
        isDisposed.set(true);
    }

    @Override
    public boolean isDisposed() {
        return isDisposed.get();
    }
}
