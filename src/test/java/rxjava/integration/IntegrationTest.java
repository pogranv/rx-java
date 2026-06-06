package rxjava.integration;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Timeout;
import rxjava.core.Observable;
import rxjava.core.Observer;
import rxjava.core.Disposable;
import rxjava.schedulers.Schedulers;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.*;

@DisplayName("Integration Tests")
class IntegrationTest {

    @Nested
    @DisplayName("Real-world Scenarios")
    @Timeout(value = 10, unit = TimeUnit.SECONDS)
    class RealWorldScenarios {

        @Test
        @DisplayName("Should simulate data processing pipeline")
        void shouldSimulateDataProcessingPipeline() throws InterruptedException {
            // Given
            CountDownLatch latch = new CountDownLatch(1);
            List<String> results = Collections.synchronizedList(new ArrayList<>());
            AtomicReference<String> subscribeThread = new AtomicReference<>();
            AtomicReference<String> observeThread = new AtomicReference<>();

            // Simulate reading data from database
            Observable<String> dataSource = Observable.create(emitter -> {
                subscribeThread.set(Thread.currentThread().getName());
                // Simulate database query
                Thread.sleep(50);
                emitter.onNext("user1");
                emitter.onNext("user2");
                emitter.onNext("user3");
                emitter.onNext("admin");
                emitter.onComplete();
            });

            TestObserver<String> observer = new TestObserver<String>() {
                @Override
                public void onNext(String item) {
                    observeThread.set(Thread.currentThread().getName());
                    results.add(item);
                }

                @Override
                public void onComplete() {
                    super.onComplete();
                    latch.countDown();
                }
            };

            // When - process data pipeline
            dataSource
                .subscribeOn(Schedulers.io())           // Database query in I/O thread
                .filter(user -> !user.equals("admin")) // Filter out admin users
                .map(String::toUpperCase)               // Transform to uppercase
                .flatMap(user -> Observable.just(user, user + "_PROCESSED")) // Enrich data
                .observeOn(Schedulers.computation())    // Process results in computation thread
                .subscribe(observer);

            // Then
            latch.await(5, TimeUnit.SECONDS);
            assertThat(subscribeThread.get()).contains("RxJava-IO");
            assertThat(observeThread.get()).contains("RxJava-Computation");
            assertThat(results).contains(
                "USER1", "USER1_PROCESSED",
                "USER2", "USER2_PROCESSED",
                "USER3", "USER3_PROCESSED"
            );
            assertThat(results).doesNotContain("ADMIN", "ADMIN_PROCESSED");
            assertThat(observer.isCompleted()).isTrue();
        }

        @Test
        @DisplayName("Should handle concurrent data streams")
        void shouldHandleConcurrentDataStreams() throws InterruptedException {
            // Given
            int streamCount = 5;
            CountDownLatch latch = new CountDownLatch(streamCount);
            List<String> allResults = Collections.synchronizedList(new ArrayList<>());

            // When - create multiple concurrent streams
            for (int i = 0; i < streamCount; i++) {
                final int streamId = i;
                Observable.<String>create(emitter -> {
                    // Simulate varying processing times
                    Thread.sleep(streamId * 10);
                    emitter.onNext("Stream-" + streamId + "-Item-1");
                    emitter.onNext("Stream-" + streamId + "-Item-2");
                    emitter.onComplete();
                })
                .subscribeOn(Schedulers.io())
                .flatMap(item -> Observable.just(item, item + "-ENRICHED"))
                .observeOn(Schedulers.computation())
                .subscribe(new TestObserver<String>() {
                    @Override
                    public void onNext(String item) {
                        allResults.add(item);
                    }

                    @Override
                    public void onComplete() {
                        latch.countDown();
                    }
                });
            }

            // Then
            latch.await(3, TimeUnit.SECONDS);
            assertThat(allResults).hasSize(streamCount * 4); // 2 items * 2 (flatMap enrichment) per stream
            
            // Check that all streams produced results
            for (int i = 0; i < streamCount; i++) {
                final int streamId = i;
                assertThat(allResults).anyMatch(result -> result.contains("Stream-" + streamId));
            }
        }

        @Test
        @DisplayName("Should handle error propagation in complex chain")
        void shouldHandleErrorPropagationInComplexChain() throws InterruptedException {
            // Given
            CountDownLatch latch = new CountDownLatch(1);
            AtomicReference<Throwable> capturedError = new AtomicReference<>();
            List<String> processedItems = Collections.synchronizedList(new ArrayList<>());

            Observable<String> errorProneSource = Observable.create(emitter -> {
                emitter.onNext("item1");
                emitter.onNext("error");
                emitter.onNext("item3"); // This should not be processed
            });

            // When
            errorProneSource
                .subscribeOn(Schedulers.io())
                .map(item -> {
                    if (item.equals("error")) {
                        throw new RuntimeException("Processing error for: " + item);
                    }
                    return item.toUpperCase();
                })
                .filter(item -> item.startsWith("ITEM"))
                .observeOn(Schedulers.single())
                .subscribe(new TestObserver<String>() {
                    @Override
                    public void onNext(String item) {
                        processedItems.add(item);
                    }

                    @Override
                    public void onError(Throwable throwable) {
                        capturedError.set(throwable);
                        latch.countDown();
                    }
                });

            // Then
            latch.await(2, TimeUnit.SECONDS);
            assertThat(processedItems).containsExactly("ITEM1");
            assertThat(capturedError.get()).isNotNull()
                    .isInstanceOf(RuntimeException.class)
                    .hasMessage("Processing error for: error");
        }
    }

    @Nested
    @DisplayName("Resource Management")
    @Timeout(value = 5, unit = TimeUnit.SECONDS)
    class ResourceManagement {

        @Test
        @DisplayName("Should properly dispose resources in complex chains")
        void shouldProperlyDisposeResourcesInComplexChains() throws InterruptedException {
            // Given
            AtomicBoolean sourceDisposed = new AtomicBoolean(false);
            AtomicInteger itemsProcessed = new AtomicInteger(0);
            CountDownLatch processingStarted = new CountDownLatch(1);

            Observable<Integer> slowSource = Observable.create(emitter -> {
                try {
                    for (int i = 0; i < 10; i++) {
                        if (emitter.isDisposed()) {
                            sourceDisposed.set(true);
                            return;
                        }
                        emitter.onNext(i);
                        itemsProcessed.incrementAndGet();
                        if (i == 2) {
                            processingStarted.countDown();
                        }
                        Thread.sleep(100); // Simulate slow processing
                    }
                    emitter.onComplete();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });

            // When
            Disposable subscription = slowSource
                .subscribeOn(Schedulers.io())
                .map(x -> x * 2)
                .filter(x -> x < 20)
                .observeOn(Schedulers.computation())
                .subscribe(new TestObserver<>());

            // Wait for processing to start, then dispose
            processingStarted.await(1, TimeUnit.SECONDS);
            subscription.dispose();

            // Give some time to check disposal effect
            Thread.sleep(200);

            // Then
            assertThat(subscription.isDisposed()).isTrue();
            assertThat(sourceDisposed.get()).isTrue();
            assertThat(itemsProcessed.get()).isLessThan(10); // Should stop early
        }
    }

    @Nested
    @DisplayName("Performance Tests")
    @Timeout(value = 15, unit = TimeUnit.SECONDS)
    class PerformanceTests {

        @Test
        @DisplayName("Should handle high-throughput data processing")
        void shouldHandleHighThroughputDataProcessing() throws InterruptedException {
            // Given
            int dataCount = 10000;
            CountDownLatch latch = new CountDownLatch(1);
            AtomicInteger processedCount = new AtomicInteger(0);
            long startTime = System.currentTimeMillis();

            Observable<Integer> highVolumeData = Observable.create(emitter -> {
                for (int i = 0; i < dataCount; i++) {
                    if (emitter.isDisposed()) {
                        return;
                    }
                    emitter.onNext(i);
                }
                emitter.onComplete();
            });

            // When
            highVolumeData
                .subscribeOn(Schedulers.computation())
                .filter(x -> x % 2 == 0)  // Filter even numbers
                .map(x -> x * x)          // Square them
                .observeOn(Schedulers.io())
                .subscribe(new TestObserver<Integer>() {
                    @Override
                    public void onNext(Integer item) {
                        processedCount.incrementAndGet();
                    }

                    @Override
                    public void onComplete() {
                        latch.countDown();
                    }
                });

            // Then
            latch.await(10, TimeUnit.SECONDS);
            long endTime = System.currentTimeMillis();
            long processingTime = endTime - startTime;

            assertThat(processedCount.get()).isEqualTo(dataCount / 2); // Half are even
            assertThat(processingTime).isLessThan(5000); // Should complete within 5 seconds
        }

        @Test
        @DisplayName("Should handle multiple concurrent high-load streams")
        void shouldHandleMultipleConcurrentHighLoadStreams() throws InterruptedException {
            // Given
            int streamCount = 10;
            int itemsPerStream = 1000;
            CountDownLatch latch = new CountDownLatch(streamCount);
            AtomicInteger totalProcessed = new AtomicInteger(0);

            // When
            for (int streamId = 0; streamId < streamCount; streamId++) {
                Observable.<Integer>create(emitter -> {
                    for (int i = 0; i < itemsPerStream; i++) {
                        if (emitter.isDisposed()) {
                            return;
                        }
                        emitter.onNext(i);
                    }
                    emitter.onComplete();
                })
                .subscribeOn(Schedulers.computation())
                .map(x -> x + 1)
                .filter(x -> x % 10 == 0)
                .observeOn(Schedulers.io())
                .subscribe(new TestObserver<Integer>() {
                    @Override
                    public void onNext(Integer item) {
                        totalProcessed.incrementAndGet();
                    }

                    @Override
                    public void onComplete() {
                        latch.countDown();
                    }
                });
            }

            // Then
            latch.await(8, TimeUnit.SECONDS);
            // Each stream: 1000 items -> map(+1) -> filter(%10==0) -> 100 items
            // Total: 10 streams * 100 items = 1000
            assertThat(totalProcessed.get()).isEqualTo(streamCount * 100);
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