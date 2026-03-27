package ru.mephi.malskiy;

public class EmitterImpl<T> implements Emitter<T> {
    private final Observer<? super T> observer;
    private final Disposable disposable;
    private boolean terminated = false;

    public EmitterImpl(Observer<? super T> observer, Disposable disposable) {
        this.observer = observer;
        this.disposable = disposable;
    }

    @Override
    public void onNext(T item) {
        if (terminated || disposable.isDisposed()) { // если поток завершон или подписка отменена
            return; // ничего не делаем
        }

        observer.onNext(item); // передаем элемент подписчику
    }

    @Override
    public void onError(Throwable t) {
        if (terminated || disposable.isDisposed()) {
            return;
        }

        terminated = true; // помечаем поток как завершенный
        observer.onError(t); // передаем ошибку подписчику

    }

    @Override
    public void onComplete() {
        if (terminated || disposable.isDisposed()) {
            return;
        }

        terminated = true;
        observer.onComplete(); // сообщаем что поток завершен
    }

    @Override
    public boolean isDisposed() {
        return disposable.isDisposed(); // проверяем подписку
    }
}
