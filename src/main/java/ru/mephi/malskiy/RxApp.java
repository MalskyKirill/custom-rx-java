package ru.mephi.malskiy;

import ru.mephi.malskiy.core.Observable;
import ru.mephi.malskiy.core.Observer;
import ru.mephi.malskiy.scheduler.SchedulersFabric;

public class RxApp {

    public static void main(String[] args) throws InterruptedException {
        Observable.<Integer>create(emitter -> {
                System.out.println("source thread: " + Thread.currentThread().getName());
                emitter.onNext(1);
                emitter.onNext(2);
                emitter.onComplete();
            })
            .subscribeOn(SchedulersFabric.io())
            .observeOn(SchedulersFabric.single())
            .subscribe(new Observer<Integer>() {
                @Override
                public void onNext(Integer item) {
                    System.out.println("onNext: " + item + ", thread=" + Thread.currentThread().getName());
                }

                @Override
                public void onError(Throwable t) {
                    System.out.println("onError: " + t.getMessage());
                }

                @Override
                public void onComplete() {
                    System.out.println("onComplete, thread=" + Thread.currentThread().getName());
                }
            });

        Thread.sleep(2000);
        SchedulersFabric.shutdownAll();
    }
}
