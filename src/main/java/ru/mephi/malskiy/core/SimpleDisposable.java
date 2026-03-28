package ru.mephi.malskiy.core;

import ru.mephi.malskiy.core.Disposable;

import java.util.concurrent.atomic.AtomicBoolean;

public class SimpleDisposable implements Disposable {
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
