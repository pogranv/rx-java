package rxjava.schedulers;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Timeout;
import rxjava.core.Observable;
import rxjava.core.Observer;
import rxjava.core.Disposable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.*;

@DisplayName("Schedulers Tests")
class SchedulersTest {

    @Nested
    @DisplayName("Basic Scheduler Tests")
    class BasicSchedulerTests {

        @Test
        @DisplayName("Should provide different scheduler instances")
        void shouldProvideDifferentSchedulerInstances() {
            // Given & When
            Scheduler io1 = Schedulers.io();
            Scheduler io2 = Schedulers.io();
            Scheduler computation1 = Schedulers.computation();
            Scheduler computation2 = Schedulers.computation();
            Scheduler single1 = Schedulers.single();
            Scheduler single2 = Schedulers.single();

            // Then
            assertThat(io1).isSameAs(io2);
            assertThat(computation1).isSameAs(computation2);
            assertThat(single1).isSameAs(single2);
            assertThat(io1).isNotSameAs(computation1).isNotSameAs(single1);
        }

        @Test
        @DisplayName("Should create workers from schedulers")
        void shouldCreateWorkersFromSchedulers() {
            // Given
            Scheduler ioScheduler = Schedulers.io();
            Scheduler computationScheduler = Schedulers.computation();
            Scheduler singleScheduler = Schedulers.single();

            // When
            Scheduler.Worker ioWorker = ioScheduler.createWorker();
            Scheduler.Worker computationWorker = computationScheduler.createWorker();
            Scheduler.Worker singleWorker = singleScheduler.createWorker();

            // Then
            assertThat(ioWorker).isNotNull();
            assertThat(computationWorker).isNotNull();
            assertThat(singleWorker).isNotNull();

            // Cleanup
            ioWorker.dispose();
            computationWorker.dispose();
            singleWorker.dispose();
        }
    }

    @Nested
    @DisplayName("SubscribeOn Tests")
    @Timeout(value = 5, unit = TimeUnit.SECONDS)
    class SubscribeOnTests {

        @Test
        @DisplayName("Should execute subscription on IO scheduler")
        void shouldExecuteSubscriptionOnIoScheduler() throws InterruptedException {
            // Given
            CountDownLatch latch = new CountDownLatch(1);
            AtomicReference<String> threadName = new AtomicReference<>();

            Observable<String> observable = Observable.create(emitter -> {
                threadName.set(Thread.currentThread().getName());
                emitter.onNext("test");
                emitter.onComplete();
                latch.countDown();
            });

            // When
            observable.subscribeOn(Schedulers.io())
                     .subscribe(new TestObserver<>());

            // Then
            latch.await(2, TimeUnit.SECONDS);
            assertThat(threadName.get()).contains("RxJava-IO");
        }

        @Test
        @DisplayName("Should execute subscription on computation scheduler")
        void shouldExecuteSubscriptionOnComputationScheduler() throws InterruptedException {
            // Given
            CountDownLatch latch = new CountDownLatch(1);
            AtomicReference<String> threadName = new AtomicReference<>();

            Observable<String> observable = Observable.create(emitter -> {
                threadName.set(Thread.currentThread().getName());
                emitter.onNext("test");
                emitter.onComplete();
                latch.countDown();
            });

            // When
            observable.subscribeOn(Schedulers.computation())
                     .subscribe(new TestObserver<>());

            // Then
            latch.await(2, TimeUnit.SECONDS);
            assertThat(threadName.get()).contains("RxJava-Computation");
        }

        @Test
        @DisplayName("Should execute subscription on single scheduler")
        void shouldExecuteSubscriptionOnSingleScheduler() throws InterruptedException {
            // Given
            CountDownLatch latch = new CountDownLatch(1);
            AtomicReference<String> threadName = new AtomicReference<>();

            Observable<String> observable = Observable.create(emitter -> {
                threadName.set(Thread.currentThread().getName());
                emitter.onNext("test");
                emitter.onComplete();
                latch.countDown();
            });

            // When
            observable.subscribeOn(Schedulers.single())
                     .subscribe(new TestObserver<>());

            // Then
            latch.await(2, TimeUnit.SECONDS);
            assertThat(threadName.get()).contains("RxJava-Single");
        }
    }

    @Nested
    @DisplayName("ObserveOn Tests")
    @Timeout(value = 5, unit = TimeUnit.SECONDS)
    class ObserveOnTests {

        @Test
        @DisplayName("Should observe on specified scheduler")
        void shouldObserveOnSpecifiedScheduler() throws InterruptedException {
            // Given
            CountDownLatch latch = new CountDownLatch(1);
            AtomicReference<String> observeThreadName = new AtomicReference<>();

            TestObserver<String> observer = new TestObserver<String>() {
                @Override
                public void onNext(String item) {
                    observeThreadName.set(Thread.currentThread().getName());
                    super.onNext(item);
                    latch.countDown();
                }
            };

            // When
            Observable.just("test")
                     .observeOn(Schedulers.computation())
                     .subscribe(observer);

            // Then
            latch.await(2, TimeUnit.SECONDS);
            assertThat(observeThreadName.get()).contains("RxJava-Computation");
        }

        @Test
        @DisplayName("Should combine subscribeOn and observeOn")
        void shouldCombineSubscribeOnAndObserveOn() throws InterruptedException {
            // Given
            CountDownLatch subscribeLatch = new CountDownLatch(1);
            CountDownLatch observeLatch = new CountDownLatch(1);
            AtomicReference<String> subscribeThreadName = new AtomicReference<>();
            AtomicReference<String> observeThreadName = new AtomicReference<>();

            Observable<String> observable = Observable.create(emitter -> {
                subscribeThreadName.set(Thread.currentThread().getName());
                emitter.onNext("test");
                emitter.onComplete();
                subscribeLatch.countDown();
            });

            TestObserver<String> observer = new TestObserver<String>() {
                @Override
                public void onNext(String item) {
                    observeThreadName.set(Thread.currentThread().getName());
                    super.onNext(item);
                    observeLatch.countDown();
                }
            };

            // When
            observable.subscribeOn(Schedulers.io())
                     .observeOn(Schedulers.single())
                     .subscribe(observer);

            // Then
            subscribeLatch.await(2, TimeUnit.SECONDS);
            observeLatch.await(2, TimeUnit.SECONDS);
            assertThat(subscribeThreadName.get()).contains("RxJava-IO");
            assertThat(observeThreadName.get()).contains("RxJava-Single");
        }
    }

    @Nested
    @DisplayName("Concurrent Execution Tests")
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    class ConcurrentExecutionTests {

        @Test
        @DisplayName("Should handle multiple concurrent subscriptions")
        void shouldHandleMultipleConcurrentSubscriptions() throws InterruptedException {
            // Given
            int taskCount = 10;
            CountDownLatch latch = new CountDownLatch(taskCount);
            List<String> threadNames = Collections.synchronizedList(new ArrayList<>());

            // When
            for (int i = 0; i < taskCount; i++) {
                final int taskId = i;
                Observable.create(emitter -> {
                    threadNames.add(Thread.currentThread().getName());
                    emitter.onNext("Task-" + taskId);
                    emitter.onComplete();
                    latch.countDown();
                })
                .subscribeOn(Schedulers.io())
                .subscribe(new TestObserver<>());
            }

            // Then
            latch.await(5, TimeUnit.SECONDS);
            assertThat(threadNames).hasSize(taskCount);
            assertThat(threadNames).allMatch(name -> name.contains("RxJava-IO"));
        }

        @Test
        @DisplayName("Should maintain order in single scheduler")
        void shouldMaintainOrderInSingleScheduler() throws InterruptedException {
            // Given
            int taskCount = 5;
            CountDownLatch latch = new CountDownLatch(taskCount);
            List<Integer> executionOrder = Collections.synchronizedList(new ArrayList<>());

            // When
            for (int i = 0; i < taskCount; i++) {
                final int taskId = i;
                Observable.create(emitter -> {
                    executionOrder.add(taskId);
                    emitter.onNext(taskId);
                    emitter.onComplete();
                    latch.countDown();
                })
                .subscribeOn(Schedulers.single())
                .subscribe(new TestObserver<>());
            }

            // Then
            latch.await(3, TimeUnit.SECONDS);
            assertThat(executionOrder).containsExactly(0, 1, 2, 3, 4);
        }
    }

    @Nested
    @DisplayName("Worker Disposal Tests")
    @Timeout(value = 5, unit = TimeUnit.SECONDS)
    class WorkerDisposalTests {

        @Test
        @DisplayName("Should cancel scheduled tasks when worker is disposed")
        void shouldCancelScheduledTasksWhenWorkerIsDisposed() throws InterruptedException {
            // Given
            Scheduler scheduler = Schedulers.computation();
            Scheduler.Worker worker = scheduler.createWorker();
            AtomicInteger executedTasks = new AtomicInteger(0);
            CountDownLatch startLatch = new CountDownLatch(1);

            // When
            for (int i = 0; i < 5; i++) {
                worker.schedule(() -> {
                    try {
                        startLatch.await(1, TimeUnit.SECONDS);
                        executedTasks.incrementAndGet();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                });
            }

            // Dispose worker before tasks execute
            worker.dispose();
            startLatch.countDown();

            // Give some time for tasks to potentially execute
            Thread.sleep(100);

            // Then
            assertThat(worker.isDisposed()).isTrue();
            // Some tasks might have started before disposal
            assertThat(executedTasks.get()).isLessThan(5);
        }
    }

    @Nested
    @DisplayName("Thread Safety Tests")
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    class ThreadSafetyTests {

        @Test
        @DisplayName("Should handle concurrent disposals safely")
        void shouldHandleConcurrentDisposalsSafely() throws InterruptedException {
            // Given
            int workerCount = 10;
            CountDownLatch latch = new CountDownLatch(workerCount);
            List<Scheduler.Worker> workers = new ArrayList<>();

            // Create workers
            for (int i = 0; i < workerCount; i++) {
                workers.add(Schedulers.computation().createWorker());
            }

            // When - dispose workers concurrently
            for (Scheduler.Worker worker : workers) {
                new Thread(() -> {
                    worker.dispose();
                    latch.countDown();
                }).start();
            }

            // Then
            latch.await(3, TimeUnit.SECONDS);
            workers.forEach(worker -> assertThat(worker.isDisposed()).isTrue());
        }
    }

    private static class TestObserver<T> implements Observer<T> {
        private final List<T> values = new ArrayList<>();
        private final AtomicReference<Throwable> error = new AtomicReference<>();
        private final AtomicBoolean completed = new AtomicBoolean(false);
        private volatile Disposable disposable;

        @Override
        public void onSubscribe(Disposable disposable) {
            this.disposable = disposable;
        }

        @Override
        public void onNext(T item) {
            values.add(item);
        }

        @Override
        public void onError(Throwable throwable) {
            error.set(throwable);
        }

        @Override
        public void onComplete() {
            completed.set(true);
        }

        public List<T> getValues() {
            return new ArrayList<>(values);
        }

        public boolean hasError() {
            return error.get() != null;
        }

        public Throwable getError() {
            return error.get();
        }

        public boolean isCompleted() {
            return completed.get();
        }

        public Disposable getDisposable() {
            return disposable;
        }
    }
}