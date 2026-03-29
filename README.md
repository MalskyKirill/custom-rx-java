# Курсовой проект по Многопоточному и асинхронному программированию на Java (Custom RX Java) НИЯУ МИФИ

Учебный проект по реализации упрощённой версии библиотеки RxJava с использованием базовых концепций реактивного программирования.

## Описание проекта

Учебный проект по реализации упрощённой версии библиотеки RxJava с использованием базовых концепций реактивного программирования.

Проект демонстрирует базовые идеи RxJava:

- источник данных `Observable`
- подписчик `Observer`
- создание потока через `Observable.create(...)`
- операторы `map`, `filter`, `flatMap`
- управление потоками через `Scheduler`
- обработка ошибок
- отмена подписки через `Disposable`

---

# Отчёт

## Архитектура реализованной системы

Архитектура проекта построена вокруг основных сущностей реактивного программирования.

### 1. Observable

Класс `Observable<T>` является источником данных. Он хранит объект `ObservableOnSubscribe<T>`, который описывает, как именно будут генерироваться события.

Создание нового потока выполняется через статический метод:

```java
public static <T> Observable<T> create(ObservableOnSubscribe<T> source)
```

Подписка на поток выполняется методом:

```java
public Disposable subscribe(Observer<? super T> observer)
```

При вызове `subscribe(...)` создаётся `EmitterImpl<T>`, который связывает источник данных и подписчика. Через него source отправляет элементы, ошибку или сигнал завершения.

### 2. Observer

`Observer<T>` — это интерфейс наблюдателя, который принимает события потока:

- `onNext(T item)` — получение нового элемента;
- `onError(Throwable t)` — получение ошибки;
- `onComplete()` — завершение.

`Observer` описывает реакцию подписчика на изменения в потоке.

### 3. Emitter

`Emitter<T>` используется внутри `Observable.create(...)`. Это объект, через который источник данных передаёт события подписчику.

Он поддерживает:

- `onNext(T item)`
- `onError(Throwable t)`
- `onComplete()`
- `isDisposed()`

`isDisposed()` позволяет прекращать генерацию событий, если подписка уже отменена.

### 4. Disposable

`Disposable` используется для управления жизненным циклом подписки.

Методы:

- `dispose()` — отменить подписку;
- `isDisposed()` — проверить, отменена ли подписка.

В проекте реализован `SimpleDisposable`, который хранит состояние подписки и позволяет прекратить доставку событий downstream.

### 5. EmitterImpl

`EmitterImpl<T>` связывает `Observer` и `Disposable`. Он отвечает за фактическую передачу событий подписчику и за контроль терминальных состояний потока.

Для корректной работы в многопоточной среде флаг завершения реализован через `AtomicBoolean`, поскольку при использовании `subscribeOn`, `observeOn` и `flatMap` сигналы могут приходить из разных потоков.

### 6. Операторы

Операторы `map`, `filter` и `flatMap` реализованы как методы класса `Observable`. Каждый оператор создаёт новый `Observable`, подписывается на предыдущий и преобразует входящий поток.

#### map

Преобразует каждый входной элемент с помощью функции `mapper`.

#### filter

Пропускает только те элементы, которые удовлетворяют предикату.

#### flatMap

Преобразует каждый входной элемент во внутренний `Observable`, а затем объединяет элементы всех внутренних потоков в один результирующий поток.

Для `flatMap` используется сигнатура:

```java
public <R> Observable<R> flatMap(Function<? super T, ? extends Observable<? extends R>> mapper)
```

Она обеспечивает более корректную работу с generics и wildcard-типами.

### 7. Поток выполнения

Поддержка потоков реализована через абстракцию `Scheduler`. Это позволяет отделить логику генерации и обработки событий от конкретного механизма выполнения задач.

Методы `subscribeOn(...)` и `observeOn(...)` позволяют вынести генерацию событий и обработку результатов в разные потоки.

---

## Принципы работы Schedulers, различия и области применения

В библиотеке `Scheduler` — это интерфейс с методом:

```java
void execute(Runnable task);
```

Он абстрагирует запуск задачи и позволяет использовать разные стратегии выполнения.

### 1. IOThreadScheduler

`IOThreadScheduler` основан на `Executors.newCachedThreadPool()`.

Особенности:
- хорошо подходит для операций ввода-вывода;
- может создавать новые потоки по мере необходимости;
- эффективен для задач, которые часто блокируются.

Область применения:
- чтение файлов;
- сетевые запросы;
- работа с базой данных;
- любые I/O-bound операции.

### 2. ComputationScheduler

`ComputationScheduler` основан на `Executors.newFixedThreadPool(...)`.

Особенности:
- количество потоков ограничено;
- хорошо подходит для CPU-bound задач;
- предотвращает бесконтрольное разрастание числа потоков.

Область применения:
- вычисления;
- преобразование данных;
- обработка, нагружающая процессор.

### 3. SingleThreadScheduler

`SingleThreadScheduler` основан на `Executors.newSingleThreadExecutor()`.

Особенности:
- все задачи выполняются в одном потоке;
- сохраняется последовательный порядок выполнения;
- удобно использовать там, где важен детерминированный порядок событий.

Область применения:
- последовательная обработка событий;
- тесты;
- ситуации, где важен порядок доставки.

### 4. Класс SchedulersFabric

Класс `SchedulersFabric` предоставляет готовые singleton-экземпляры:

- `Schedulers.io()`
- `Schedulers.computation()`
- `Schedulers.single()`

### 5. subscribeOn

`subscribeOn(Scheduler scheduler)` переносит выполнение источника `Observable` в указанный scheduler.

То есть код внутри `Observable.create(...)` начинает выполняться в другом потоке.

Пример:

```java
observable
    .subscribeOn(Schedulers.io())
    .subscribe(...)
```

Применение:
- запуск I/O-задач в фоновом потоке;
- вынесение генерации событий из main-thread.

### 6. observeOn

`observeOn(Scheduler scheduler)` переносит вызовы `onNext`, `onError` и `onComplete` в указанный scheduler.

Источник может работать в одном потоке, а обработка событий — в другом.

Пример:

```java
observable
    .observeOn(Schedulers.single())
    .subscribe(...)
```

Применение:
- переключение потока обработки;
- сериализация обработки событий;
- отделение источника данных от потребителя.

### 7. Ограничения текущей реализации scheduler-ов

В реализации есть несколько ограничений:

1. `subscribeOn` и `observeOn` не реализуют полноценное распространение отмены подписки вверх по цепочке (`upstream cancel propagation`), как в RxJava.
2. Уже отправленные в `ExecutorService` задачи могут продолжить выполняться даже после `dispose()`, хотя результаты больше не будут доставлены подписчику.
3. Если scheduler использует пул потоков, желательно добавить `shutdown()`, иначе потоки живут до завершения JVM.

---

## Процесс тестирования и основные сценарии

Для проверки библиотеки использовались unit-тесты на JUnit 5. Тестирование охватывает как базовую функциональность, так и работу операторов и многопоточности.

### 1. Базовые компоненты

Проверяются:
- корректная передача элементов подписчику;
- вызов `onComplete()`;
- передача ошибок через `onError()`;
- игнорирование событий после завершения потока;
- игнорирование событий после ошибки.

Основные тесты:
- `shouldEmitItemsToObserver`
- `shouldCallOnComplete`
- `shouldCallOnErrorWhenSourceThrows`
- `shouldIgnoreEventsAfterComplete`
- `shouldIgnoreEventsAfterError`

### 2. Операторы

Проверяются:
- корректная работа `map`;
- корректная работа `filter`;
- совместная работа `map` и `filter`;
- ошибки внутри `mapper`;
- ошибки внутри `predicate`.

Основные тесты:
- `mapShouldTransformItems`
- `filterShouldSkipUnwantedItems`
- `mapShouldSendErrorIfMapperThrows`
- `filterShouldSendErrorIfPredicateThrows`
- `mapAndFilterShouldWorkTogether`

### 3. flatMap

Проверяются:
- преобразование элементов во внутренние `Observable`;
- объединение результатов;
- ошибка внутри `mapper`;
- ошибка во внутреннем `Observable`;
- завершение только после завершения внешнего и всех внутренних потоков.

Основные тесты:
- `flatMapShouldTransformItemsIntoInnerObservables`
- `flatMapShouldSendErrorIfMapperThrows`
- `flatMapShouldSendErrorIfInnerObservableFails`
- `flatMapShouldCompleteOnlyAfterOuterAndInnerCompletion`

### 4. Disposable

Проверяются:
- начальное состояние подписки;
- изменение состояния после `dispose()`;
- повторный вызов `dispose()`.

Основные тесты:
- `disposableShouldBeActiveInitially`
- `disposableShouldChangeStateAfterDispose`
- `disposeShouldBeIdempotent`

### 5. Scheduler и многопоточность

Проверяются:
- выполнение задач в `io`, `computation` и `single`;
- выполнение всех задач `SingleThreadScheduler` в одном потоке;
- работа `subscribeOn`;
- работа `observeOn`;
- сохранение порядка событий для `single` scheduler;
- доставка ошибок в асинхронном режиме.

Основные тесты:
- `ioSchedulerShouldExecuteTask`
- `computationSchedulerShouldExecuteTask`
- `singleSchedulerShouldExecuteTask`
- `singleSchedulerShouldUseSameThreadForAllTasks`
- `subscribeOnShouldRunSourceInAnotherThread`
- `observeOnShouldMoveObserverCallbacksToSchedulerThread`
- `subscribeOnAndObserveOnShouldUseDifferentExecutionStages`
- `observeOnSingleShouldPreserveOrder`
- `observeOnShouldDeliverError`

### 6. Подход к тестированию асинхронности

Для тестирования многопоточных сценариев удобно использовать:

- `CountDownLatch`
- `TimeUnit`
- проверку имён потоков
- проверку порядка элементов

Такой подход позволяет убедиться, что события действительно переносятся между потоками и доставляются ожидаемым образом.

---

## Примеры использования реализованной библиотеки

Ниже приведены типовые сценарии использования API библиотеки.

### 1. Базовый поток с преобразованием и фильтрацией

```java
Observable.<Integer>create(emitter -> {  // генерируем элементы
    for (int i = 1; i <= 10; i++) {
        if (emitter.isDisposed()) return;
        emitter.onNext(i);
    }
    emitter.onComplete();
})
    .map(x -> x * 2)   // мапим значения
    .filter(x -> x % 4 == 0)  // фильтруем
    .subscribe(new Observer<Integer>() {  // получаем финальный поток
        @Override
        public void onNext(Integer item) {
            System.out.println("item = " + item);
        }

        @Override
        public void onError(Throwable t) {
            t.printStackTrace();
        }

        @Override
        public void onComplete() {
            System.out.println("done");
        }
    });
```

### 2. Переключение потоков через `subscribeOn` и `observeOn`

```java
Observable.<String>create(emitter -> {
    emitter.onNext("load-from-io");
    emitter.onComplete();
})
    .subscribeOn(SchedulersFabric.io())     // источник работает в I/O-пуле
    .observeOn(SchedulersFabric.single())   // обрабатываем события в одном потоке
    .subscribe(new Observer<String>() {
        @Override
        public void onNext(String item) {
            System.out.println(Thread.currentThread().getName() + ": " + item);
        }

        @Override
        public void onError(Throwable t) {
            t.printStackTrace();
        }

        @Override
        public void onComplete() {
            System.out.println("completed");
        }
    });
```

`subscribeOn(...)` переносит **генерацию** данных в фоновый поток, а`observeOn(...)` переносит **доставку** событий подписчику в другой поток это позволяет разделять I/O и последовательную обработку результатов.

### 3. `flatMap` для объединения нескольких внутренних потоков

```java
Observable.<Integer>create(emitter -> {
    emitter.onNext(1);
    emitter.onNext(2);
    emitter.onComplete();
})
    .flatMap(x -> Observable.<String>create(inner -> { // каждый внешний элемент разворачивается во внутренний `Observable`
        inner.onNext("value-" + x);
        inner.onNext("value-" + (x * 10));
        inner.onComplete();
    }))
    .subscribe(new Observer<String>() { // значения из внутренних потоков объединяются в единый поток.
        @Override
        public void onNext(String item) {
            System.out.println(item);
        }

        @Override
        public void onError(Throwable t) {
            t.printStackTrace();
        }

        @Override
        public void onComplete() {
            System.out.println("flatMap done");
        }
    });
```

Каждый внешний элемент разворачивается во внутренний `Observable`, после чего значения из всех внутренних потоков объединяются в единый поток.

### 4. Остановка обработки через `Disposable`

```java
Disposable disposable = Observable.<Integer>create(emitter -> {
    for (int i = 0; i < 1000; i++) {
        if (emitter.isDisposed()) return;
        emitter.onNext(i);
    }
    emitter.onComplete();
}).subscribe(new Observer<Integer>() {
    @Override
    public void onNext(Integer item) {
        System.out.println(item);
    }

    @Override
    public void onError(Throwable t) {
        t.printStackTrace();
    }

    @Override
    public void onComplete() {
        System.out.println("done");
    }
});

disposable.dispose(); // отменяем подписку
```

После `dispose()` подписка считается отменённой, и источник может прекратить генерацию данных, проверяя `emitter.isDisposed()`.

---

## Важные замечания по реализации

1. Нельзя импортировать:
```java
import java.util.Observable;
import java.util.Observer;
```

потому что они конфликтуют с пользовательскими классами.

2. В `Observable` важно использовать сигнатуру:
```java
public Disposable subscribe(Observer<? super T> observer)
```

3. Для `flatMap` предпочтительна сигнатура:
```java
public <R> Observable<R> flatMap(Function<? super T, ? extends Observable<? extends R>> mapper)
```

4. Если компилятор теряет тип в `create(...)`, можно явно указывать:
```java
Observable.<Integer>create(...)
```

---

## Недостатки и возможные улучшения

Разработанная библиотека является упрощённой реализацией RxJava и имеет ряд ограничений.

1. `Disposable` реализован в упрощённом виде и не обеспечивает полноценное управление всей цепочкой операторов.
2. `subscribeOn` и `observeOn` не реализуют полное upstream cancel propagation.
3. Уже запущенные scheduler-задачи могут продолжать выполняться после `dispose()`.
4. `flatMap` не гарантирует сохранение порядка элементов.
5. В библиотеке отсутствует backpressure.


---

## Сборка и тестирование

Запуск тестов:

```bash
mvn test
```

Компиляция проекта:

```bash
mvn compile
```

---

## Вывод

В рамках проекта была реализована кастомная библиотека реактивного программирования на Java. Были созданы базовые компоненты `Observable`, `Observer`, `Emitter`, `Disposable`, реализованы операторы `map`, `filter`, `flatMap`, добавлена поддержка `Scheduler`, а также методы `subscribeOn` и `observeOn`.

Проект позволяет на практике понять основные принципы RxJava: потоковую обработку данных, реактивные цепочки, обработку ошибок и переключение потоков выполнения.
