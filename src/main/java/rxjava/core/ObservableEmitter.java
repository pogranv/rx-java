package rxjava.core;

public interface ObservableEmitter<T> {
    void onNext(T item);
    void onError(Throwable throwable);
    void onComplete();
    boolean isDisposed();
}