package ru.mephi.malskiy;

public class RxApp {
    public static void main(String[] args) {
        Observable<Integer> observable = Observable.create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(5);
            emitter.onNext(8);
//            emitter.onError(new Throwable("Ошибка"));
            emitter.onComplete();
        });

        observable.subscribe(new Observer<Integer>() {
            @Override
            public void onNext(Integer item) {
                System.out.println(item);
            }

            @Override
            public void onError(Throwable t) {
                System.out.println(t.getMessage());
            }

            @Override
            public void onComplete() {
                System.out.println("Поток завершен");
            }
        });
    }
}
