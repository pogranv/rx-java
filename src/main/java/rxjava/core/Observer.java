package rxjava.core;

public interface Observer<T> {
    void onSubscribe(Disposable disposable);
    void onNext(T item);
    void onError(Throwable throwable);
    void onComplete();
}