package ru.mephi.malskiy;

// поставщик данных
public class Observable<T> {
    private final ObservableOnSubscribe<T> source; // поле для хранения источника данных

    private Observable(ObservableOnSubscribe<T> source) { // приватный конструктор что бы создавать обьекты только через метод create
        this.source = source;
    }

    private static <T> Observable<T> create(ObservableOnSubscribe<T> source) {
        return new Observable<>(source); // вернули Observable с источником данных
    }

    public Disposable subscribe(Observer<T> observer) { // подписка на поток
        SimpleDisposable disposable = new SimpleDisposable(); // состояние подписки

        Emitter<T> emitter = new Emitter<T>() { // реализовали emitter
            private boolean terminated = false; // флаг завершения потока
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
        };

        try {
            source.subscribe(emitter); // начинаем генерировать события
        } catch (Throwable t) {
            emitter.onError(t); // исключения преобразуем в сигнал ошибки
        }

        return disposable; // возвращаем подписку
    }
}
