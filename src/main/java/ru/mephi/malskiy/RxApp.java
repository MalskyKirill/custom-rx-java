package ru.mephi.malskiy;

public class RxApp {
    public static void main(String[] args) {
        Observable<Integer> source = Observable.create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onNext(3);
            emitter.onComplete();
        });

        source.map(x -> x * 2).filter(x -> x < 5)
            .subscribe(new Observer<Integer>() {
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
                    System.out.println("onComplete");
                }
            });
    }
}
