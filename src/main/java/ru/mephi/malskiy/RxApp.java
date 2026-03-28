package ru.mephi.malskiy;

import ru.mephi.malskiy.core.Observable;
import ru.mephi.malskiy.core.Observer;

public class RxApp {

    public static void main(String[] args) {
        Observable<Integer> observable = Observable.create(emitter -> {
                emitter.onNext(1);
                emitter.onNext(2);
                emitter.onNext(3);
                emitter.onComplete();
            });

        observable
            .flatMap(x -> Observable.<Integer>create(emitter -> {
                emitter.onNext(x);
                emitter.onNext(x * 10);
                emitter.onComplete();
            }))
            .subscribe(new Observer<Integer>() {
                @Override
                public void onNext(Integer item) {
                    System.out.println("onNext: " + item);
                }

                @Override
                public void onError(Throwable t) {
                    System.out.println("onError: " + t.getMessage());
                }

                @Override
                public void onComplete() {
                    System.out.println("onComplete");
                }
            });
    }
}
