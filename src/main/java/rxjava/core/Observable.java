package rxjava.core;

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Predicate;
import rxjava.schedulers.Scheduler;

public abstract class Observable<T> {
    
    public static <T> Observable<T> create(ObservableOnSubscribe<T> source) {
        if (source == null) {
            throw new NullPointerException("ObservableOnSubscribe cannot be null");
        }
        return new ObservableCreate<>(source);
    }
    
    @SafeVarargs
    public static <T> Observable<T> just(T... items) {
        if (items == null) {
            throw new NullPointerException("Items array cannot be null");
        }
        if (items.length == 0) {
            return empty();
        }
        if (items.length == 1) {
            return new ObservableJust<>(items[0]);
        }
        return new ObservableFromArray<>(items);
    }
    
    public static <T> Observable<T> empty() {
        return new ObservableEmpty<>();
    }
    
    public final Disposable subscribe(Observer<? super T> observer) {
        if (observer == null) {
            throw new NullPointerException("Observer cannot be null");
        }
        return subscribeActual(observer);
    }
    
    protected abstract Disposable subscribeActual(Observer<? super T> observer);
    
    public final <R> Observable<R> map(Function<? super T, ? extends R> mapper) {
        if (mapper == null) {
            throw new NullPointerException("Mapper function cannot be null");
        }
        return new ObservableMap<>(this, mapper);
    }
    
    public final Observable<T> filter(Predicate<? super T> predicate) {
        if (predicate == null) {
            throw new NullPointerException("Predicate cannot be null");
        }
        return new ObservableFilter<>(this, predicate);
    }
    
    public final Observable<T> subscribeOn(Scheduler scheduler) {
        if (scheduler == null) {
            throw new NullPointerException("Scheduler cannot be null");
        }
        return new ObservableSubscribeOn<>(this, scheduler);
    }
    
    public final Observable<T> observeOn(Scheduler scheduler) {
        if (scheduler == null) {
            throw new NullPointerException("Scheduler cannot be null");
        }
        return new ObservableObserveOn<>(this, scheduler);
    }
    
    public final <R> Observable<R> flatMap(Function<? super T, ? extends Observable<? extends R>> mapper) {
        if (mapper == null) {
            throw new NullPointerException("Mapper function cannot be null");
        }
        return new ObservableFlatMap<>(this, mapper);
    }
    
    private static final class ObservableCreate<T> extends Observable<T> {
        private final ObservableOnSubscribe<T> source;
        
        ObservableCreate(ObservableOnSubscribe<T> source) {
            this.source = source;
        }
        
        @Override
        protected Disposable subscribeActual(Observer<? super T> observer) {
            CreateEmitter<T> emitter = new CreateEmitter<>(observer);
            observer.onSubscribe(emitter);
            
            try {
                source.subscribe(emitter);
            } catch (Throwable throwable) {
                emitter.onError(throwable);
            }
            
            return emitter;
        }
    }
    
    private static final class CreateEmitter<T> implements ObservableEmitter<T>, Disposable {
        private final Observer<? super T> observer;
        private final AtomicBoolean disposed = new AtomicBoolean(false);
        private final AtomicBoolean terminated = new AtomicBoolean(false);
        
        CreateEmitter(Observer<? super T> observer) {
            this.observer = observer;
        }
        
        @Override
        public void onNext(T item) {
            if (disposed.get() || terminated.get()) {
                return;
            }
            
            if (item == null) {
                onError(new NullPointerException("onNext called with null"));
                return;
            }
            
            observer.onNext(item);
        }
        
        @Override
        public void onError(Throwable throwable) {
            if (disposed.get() || terminated.getAndSet(true)) {
                return;
            }
            
            if (throwable == null) {
                throwable = new NullPointerException("onError called with null");
            }
            
            observer.onError(throwable);
        }
        
        @Override
        public void onComplete() {
            if (disposed.get() || terminated.getAndSet(true)) {
                return;
            }
            
            observer.onComplete();
        }
        
        @Override
        public boolean isDisposed() {
            return disposed.get();
        }
        
        @Override
        public void dispose() {
            disposed.set(true);
        }
    }
    
    private static final class ObservableMap<T, R> extends Observable<R> {
        private final Observable<T> source;
        private final Function<? super T, ? extends R> mapper;
        
        ObservableMap(Observable<T> source, Function<? super T, ? extends R> mapper) {
            this.source = source;
            this.mapper = mapper;
        }
        
        @Override
        protected Disposable subscribeActual(Observer<? super R> observer) {
            return source.subscribe(new MapObserver<>(observer, mapper));
        }
    }
    
    private static final class MapObserver<T, R> implements Observer<T> {
        private final Observer<? super R> downstream;
        private final Function<? super T, ? extends R> mapper;
        
        MapObserver(Observer<? super R> downstream, Function<? super T, ? extends R> mapper) {
            this.downstream = downstream;
            this.mapper = mapper;
        }
        
        @Override
        public void onSubscribe(Disposable disposable) {
            downstream.onSubscribe(disposable);
        }
        
        @Override
        public void onNext(T item) {
            try {
                R result = mapper.apply(item);
                downstream.onNext(result);
            } catch (Throwable throwable) {
                downstream.onError(throwable);
            }
        }
        
        @Override
        public void onError(Throwable throwable) {
            downstream.onError(throwable);
        }
        
        @Override
        public void onComplete() {
            downstream.onComplete();
        }
    }
    
    private static final class ObservableFilter<T> extends Observable<T> {
        private final Observable<T> source;
        private final Predicate<? super T> predicate;
        
        ObservableFilter(Observable<T> source, Predicate<? super T> predicate) {
            this.source = source;
            this.predicate = predicate;
        }
        
        @Override
        protected Disposable subscribeActual(Observer<? super T> observer) {
            return source.subscribe(new FilterObserver<>(observer, predicate));
        }
    }
    
    private static final class FilterObserver<T> implements Observer<T> {
        private final Observer<? super T> downstream;
        private final Predicate<? super T> predicate;
        
        FilterObserver(Observer<? super T> downstream, Predicate<? super T> predicate) {
            this.downstream = downstream;
            this.predicate = predicate;
        }
        
        @Override
        public void onSubscribe(Disposable disposable) {
            downstream.onSubscribe(disposable);
        }
        
        @Override
        public void onNext(T item) {
            try {
                if (predicate.test(item)) {
                    downstream.onNext(item);
                }
            } catch (Throwable throwable) {
                downstream.onError(throwable);
            }
        }
        
        @Override
        public void onError(Throwable throwable) {
            downstream.onError(throwable);
        }
        
        @Override
        public void onComplete() {
            downstream.onComplete();
        }
    }
    
    private static final class ObservableSubscribeOn<T> extends Observable<T> {
        private final Observable<T> source;
        private final Scheduler scheduler;
        
        ObservableSubscribeOn(Observable<T> source, Scheduler scheduler) {
            this.source = source;
            this.scheduler = scheduler;
        }
        
        @Override
        protected Disposable subscribeActual(Observer<? super T> observer) {
            SubscribeOnObserver<T> parent = new SubscribeOnObserver<>(observer, source);
            observer.onSubscribe(parent);
            
            parent.setDisposable(scheduler.scheduleDirect(parent));
            return parent;
        }
    }
    
    private static final class SubscribeOnObserver<T> implements Observer<T>, Disposable, Runnable {
        private final Observer<? super T> downstream;
        private final Observable<T> source;
        private final AtomicBoolean disposed = new AtomicBoolean(false);
        private volatile Disposable upstream;
        private volatile Disposable task;
        
        SubscribeOnObserver(Observer<? super T> downstream, Observable<T> source) {
            this.downstream = downstream;
            this.source = source;
        }
        
        @Override
        public void run() {
            if (!disposed.get()) {
                upstream = source.subscribeActual(this);
            }
        }
        
        void setDisposable(Disposable task) {
            this.task = task;
        }
        
        @Override
        public void onSubscribe(Disposable disposable) {
        }
        
        @Override
        public void onNext(T item) {
            if (!disposed.get()) {
                downstream.onNext(item);
            }
        }
        
        @Override
        public void onError(Throwable throwable) {
            if (!disposed.get()) {
                downstream.onError(throwable);
            }
        }
        
        @Override
        public void onComplete() {
            if (!disposed.get()) {
                downstream.onComplete();
            }
        }
        
        @Override
        public void dispose() {
            if (disposed.compareAndSet(false, true)) {
                Disposable u = upstream;
                if (u != null) {
                    u.dispose();
                }
                Disposable t = task;
                if (t != null) {
                    t.dispose();
                }
            }
        }
        
        @Override
        public boolean isDisposed() {
            return disposed.get();
        }
    }
    
    private static final class ObservableObserveOn<T> extends Observable<T> {
        private final Observable<T> source;
        private final Scheduler scheduler;
        
        ObservableObserveOn(Observable<T> source, Scheduler scheduler) {
            this.source = source;
            this.scheduler = scheduler;
        }
        
        @Override
        protected Disposable subscribeActual(Observer<? super T> observer) {
            Scheduler.Worker worker = scheduler.createWorker();
            return source.subscribe(new ObserveOnObserver<>(observer, worker));
        }
    }
    
    private static final class ObserveOnObserver<T> implements Observer<T>, Disposable {
        private final Observer<? super T> downstream;
        private final Scheduler.Worker worker;
        private final AtomicBoolean disposed = new AtomicBoolean(false);
        private volatile Disposable upstream;
        
        ObserveOnObserver(Observer<? super T> downstream, Scheduler.Worker worker) {
            this.downstream = downstream;
            this.worker = worker;
        }
        
        @Override
        public void onSubscribe(Disposable disposable) {
            this.upstream = disposable;
            downstream.onSubscribe(this);
        }
        
        @Override
        public void onNext(T item) {
            if (disposed.get()) {
                return;
            }
            
            worker.schedule(() -> {
                if (!disposed.get()) {
                    downstream.onNext(item);
                }
            });
        }
        
        @Override
        public void onError(Throwable throwable) {
            if (disposed.get()) {
                return;
            }
            
            worker.schedule(() -> {
                if (!disposed.get()) {
                    downstream.onError(throwable);
                }
            });
        }
        
        @Override
        public void onComplete() {
            if (disposed.get()) {
                return;
            }
            
            worker.schedule(() -> {
                if (!disposed.get()) {
                    downstream.onComplete();
                }
            });
        }
        
        @Override
        public void dispose() {
            if (disposed.compareAndSet(false, true)) {
                Disposable u = upstream;
                if (u != null) {
                    u.dispose();
                }
                worker.dispose();
            }
        }
        
        @Override
        public boolean isDisposed() {
            return disposed.get();
        }
    }
    
    private static final class ObservableJust<T> extends Observable<T> {
        private final T value;
        
        ObservableJust(T value) {
            this.value = value;
        }
        
        @Override
        protected Disposable subscribeActual(Observer<? super T> observer) {
            JustDisposable<T> disposable = new JustDisposable<>(observer, value);
            observer.onSubscribe(disposable);
            disposable.run();
            return disposable;
        }
    }
    
    private static final class JustDisposable<T> implements Disposable {
        private final Observer<? super T> observer;
        private final T value;
        private final AtomicBoolean disposed = new AtomicBoolean(false);
        
        JustDisposable(Observer<? super T> observer, T value) {
            this.observer = observer;
            this.value = value;
        }
        
        void run() {
            if (disposed.get()) {
                return;
            }
            
            try {
                observer.onNext(value);
                if (!disposed.get()) {
                    observer.onComplete();
                }
            } catch (Throwable throwable) {
                if (!disposed.get()) {
                    observer.onError(throwable);
                }
            }
        }
        
        @Override
        public void dispose() {
            disposed.set(true);
        }
        
        @Override
        public boolean isDisposed() {
            return disposed.get();
        }
    }
    
    private static final class ObservableFromArray<T> extends Observable<T> {
        private final T[] array;
        
        ObservableFromArray(T[] array) {
            this.array = array;
        }
        
        @Override
        protected Disposable subscribeActual(Observer<? super T> observer) {
            ArrayDisposable<T> disposable = new ArrayDisposable<>(observer, array);
            observer.onSubscribe(disposable);
            disposable.run();
            return disposable;
        }
    }
    
    private static final class ArrayDisposable<T> implements Disposable {
        private final Observer<? super T> observer;
        private final T[] array;
        private final AtomicBoolean disposed = new AtomicBoolean(false);
        
        ArrayDisposable(Observer<? super T> observer, T[] array) {
            this.observer = observer;
            this.array = array;
        }
        
        void run() {
            if (disposed.get()) {
                return;
            }
            
            try {
                for (T item : array) {
                    if (disposed.get()) {
                        return;
                    }
                    observer.onNext(item);
                }
                if (!disposed.get()) {
                    observer.onComplete();
                }
            } catch (Throwable throwable) {
                if (!disposed.get()) {
                    observer.onError(throwable);
                }
            }
        }
        
        @Override
        public void dispose() {
            disposed.set(true);
        }
        
        @Override
        public boolean isDisposed() {
            return disposed.get();
        }
    }
    
    private static final class ObservableEmpty<T> extends Observable<T> {
        
        @Override
        protected Disposable subscribeActual(Observer<? super T> observer) {
            EmptyDisposable disposable = new EmptyDisposable();
            observer.onSubscribe(disposable);
            observer.onComplete();
            return disposable;
        }
    }
    
    private static final class EmptyDisposable implements Disposable {
        
        @Override
        public void dispose() {
        }
        
        @Override
        public boolean isDisposed() {
            return true;
        }
    }
    
    private static final class ObservableFlatMap<T, R> extends Observable<R> {
        private final Observable<T> source;
        private final Function<? super T, ? extends Observable<? extends R>> mapper;
        
        ObservableFlatMap(Observable<T> source, Function<? super T, ? extends Observable<? extends R>> mapper) {
            this.source = source;
            this.mapper = mapper;
        }
        
        @Override
        protected Disposable subscribeActual(Observer<? super R> observer) {
            FlatMapObserver<T, R> parent = new FlatMapObserver<>(observer, mapper);
            observer.onSubscribe(parent);
            return source.subscribe(parent);
        }
    }
    
    private static final class FlatMapObserver<T, R> implements Observer<T>, Disposable {
        private final Observer<? super R> downstream;
        private final Function<? super T, ? extends Observable<? extends R>> mapper;
        private final AtomicBoolean disposed = new AtomicBoolean(false);
        private final ConcurrentLinkedQueue<Disposable> subscriptions = new ConcurrentLinkedQueue<>();
        private volatile Disposable upstream;
        private final AtomicBoolean done = new AtomicBoolean(false);
        
        FlatMapObserver(Observer<? super R> downstream, Function<? super T, ? extends Observable<? extends R>> mapper) {
            this.downstream = downstream;
            this.mapper = mapper;
        }
        
        @Override
        public void onSubscribe(Disposable disposable) {
            this.upstream = disposable;
        }
        
        @Override
        public void onNext(T item) {
            if (disposed.get()) {
                return;
            }
            
            try {
                Observable<? extends R> inner = mapper.apply(item);
                if (inner == null) {
                    onError(new NullPointerException("Mapper function returned null Observable"));
                    return;
                }
                
                InnerObserver innerObserver = new InnerObserver();
                subscriptions.offer(innerObserver);
                inner.subscribe(innerObserver);
                
            } catch (Throwable throwable) {
                onError(throwable);
            }
        }
        
        @Override
        public void onError(Throwable throwable) {
            if (disposed.compareAndSet(false, true)) {
                disposeAll();
                downstream.onError(throwable);
            }
        }
        
        @Override
        public void onComplete() {
            done.set(true);
            checkCompleted();
        }
        
        private void checkCompleted() {
            if (done.get() && subscriptions.isEmpty() && !disposed.get()) {
                downstream.onComplete();
            }
        }
        
        @Override
        public void dispose() {
            if (disposed.compareAndSet(false, true)) {
                disposeAll();
                Disposable u = upstream;
                if (u != null) {
                    u.dispose();
                }
            }
        }
        
        private void disposeAll() {
            Disposable subscription;
            while ((subscription = subscriptions.poll()) != null) {
                subscription.dispose();
            }
        }
        
        @Override
        public boolean isDisposed() {
            return disposed.get();
        }
        
        private final class InnerObserver implements Observer<R>, Disposable {
            private final AtomicBoolean innerDisposed = new AtomicBoolean(false);
            
            @Override
            public void onSubscribe(Disposable disposable) {
            }
            
            @Override
            public void onNext(R item) {
                if (!disposed.get() && !innerDisposed.get()) {
                    downstream.onNext(item);
                }
            }
            
            @Override
            public void onError(Throwable throwable) {
                if (!innerDisposed.compareAndSet(false, true)) {
                    return;
                }
                
                subscriptions.remove(this);
                FlatMapObserver.this.onError(throwable);
            }
            
            @Override
            public void onComplete() {
                if (!innerDisposed.compareAndSet(false, true)) {
                    return;
                }
                
                subscriptions.remove(this);
                checkCompleted();
            }
            
            @Override
            public void dispose() {
                innerDisposed.set(true);
            }
            
            @Override
            public boolean isDisposed() {
                return innerDisposed.get();
            }
        }
    }
}