package ru.mephi.malskiy;

// поставщик данных
public class Observable<T> {
    private final ObservableOnSubscribe<T> source; // поле для хранения источника данных

    private Observable(ObservableOnSubscribe<T> source) { // приватный конструктор что бы создавать обьекты только через метод create
        this.source = source;
    }

    public static <T> Observable<T> create(ObservableOnSubscribe<T> source) {
        return new Observable<>(source); // вернули Observable с источником данных
    }

    public Disposable subscribe(Observer<T> observer) { // подписка на поток
        SimpleDisposable disposable = new SimpleDisposable(); // состояние подписки

        EmitterImpl emitter = new EmitterImpl(observer, disposable);

        try {
            source.subscribe(emitter); // начинаем генерировать события
        } catch (Throwable t) {
            emitter.onError(t); // исключения преобразуем в сигнал ошибки
        }

        return disposable; // возвращаем подписку
    }
}
