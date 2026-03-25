package ru.mephi.malskiy;

import java.util.function.Function;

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

    public <R> Observable<R> map(Function<? super T, ? extends R> mapper) { // мапим элементы потока
        return Observable.create(emitter -> { // создаем новый Observable
            Observable.this.subscribe(new Observer<T>() { // подписываемся на текущий Observable и создаем новый Observer
                @Override
                public void onNext(T item) { // при получении нового эломента
                    if (emitter.isDisposed()) { // если подписка отменена
                        return;
                    }

                    try {
                        R map = mapper.apply(item); // получаем новый элемент
                        emitter.onNext(map); // передаем его дальше
                    } catch (Throwable t) { // если ошибка
                        emitter.onError(t); // передаем ее
                    }
                }

                @Override
                public void onError(Throwable t) {
                    emitter.onError(t);
                }

                @Override
                public void onComplete() { // при завершении исходного потока, завершаем мапер
                    emitter.onComplete();
                }
            });
        });
    }


}
