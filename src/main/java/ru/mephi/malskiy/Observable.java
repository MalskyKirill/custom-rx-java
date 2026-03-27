package ru.mephi.malskiy;

import ru.mephi.malskiy.scheduler.Scheduler;

import java.util.function.Function;
import java.util.function.Predicate;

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

        EmitterImpl<T> emitter = new EmitterImpl<>(observer, disposable);

        try {
            source.subscribe(emitter); // начинаем генерировать события
        } catch (Throwable t) {
            emitter.onError(t); // исключения преобразуем в сигнал ошибки
        }

        return disposable; // возвращаем подписку
    }

    public <R> Observable<R> map(Function<? super T, ? extends R> mapper) { // мапим элементы потока
        return Observable.create(emitter -> { // создаем новый Observable
            Observable.this.subscribe(new Observer<T>() { // подписываемся на текущий поток и создаем новый Observer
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

    public Observable<T> filter (Predicate<? super T> predicate) { // фильтруем элементы потока
        return Observable.create(emitter -> { // новый Observable
            Observable.this.subscribe(new Observer<T>() { // подписываемся на текущий поток
                @Override
                public void onNext(T item) {
                    if (emitter.isDisposed()) {
                        return;
                    }

                    try {
                        if (predicate.test(item)) { // проверяем айтем через предикат
                            emitter.onNext(item); // если ок отправляем дальше
                        }
                    } catch (Throwable t) {
                        emitter.onError(t);
                    }
                }

                @Override
                public void onError(Throwable t) {
                    emitter.onError(t);
                }

                @Override
                public void onComplete() {
                    emitter.onComplete();
                }
            });
        });
    }

    public Observable<T> subscribeOn(Scheduler scheduler) { // передаем планировщик
        return Observable.<T>create(emitter -> { // создаем новый observable
            scheduler.execute(() -> { // передаем задачу в планировщик что бы не исполнять в текущем потоке
                if (emitter.isDisposed()) {
                    return;
                }

                Observable.this.subscribe(new Observer<T>() { // подписываемся на исходный observable
                    @Override
                    public void onNext(T item) {
                        emitter.onNext(item);
                    }

                    @Override
                    public void onError(Throwable t) {
                        emitter.onError(t);

                    }

                    @Override
                    public void onComplete() {
                        emitter.onComplete();
                    }
                });
            });
        });
    }

    public Observable<T> observeOn(Scheduler scheduler) { // перенесли доставку событий в переданный планировщик
        return Observable.create(emitter -> Observable.this.subscribe(new Observer<T>() {
            @Override
            public void onNext(T item) {
                scheduler.execute(() -> emitter.onNext(item)); // ставим задачу в планировщик
            }

            @Override
            public void onError(Throwable t) {
                scheduler.execute(() -> emitter.onError(t));
            }

            @Override
            public void onComplete() {
                scheduler.execute(emitter::onComplete); // завершаем тоже через планировщик
            }
        }));
    }


}
