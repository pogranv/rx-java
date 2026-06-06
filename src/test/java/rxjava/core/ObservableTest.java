package rxjava.core;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.*;

@DisplayName("Observable Tests")
class ObservableTest {

    @Mock
    private Observer<String> mockObserver;

    private TestObserver<String> testObserver;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        testObserver = new TestObserver<>();
    }

    @Nested
    @DisplayName("Create Method Tests")
    class CreateMethodTests {

        @Test
        @DisplayName("Should create Observable and emit values")
        void shouldCreateObservableAndEmitValues() {
            // Given
            Observable<String> observable = Observable.create(emitter -> {
                emitter.onNext("Hello");
                emitter.onNext("World");
                emitter.onComplete();
            });

            // When
            observable.subscribe(testObserver);

            // Then
            assertThat(testObserver.getValues()).containsExactly("Hello", "World");
            assertThat(testObserver.isCompleted()).isTrue();
            assertThat(testObserver.hasError()).isFalse();
        }

        @Test
        @DisplayName("Should handle errors properly")
        void shouldHandleErrorsProperly() {
            // Given
            RuntimeException testException = new RuntimeException("Test error");
            Observable<String> observable = Observable.create(emitter -> {
                emitter.onNext("Hello");
                emitter.onError(testException);
            });

            // When
            observable.subscribe(testObserver);

            // Then
            assertThat(testObserver.getValues()).containsExactly("Hello");
            assertThat(testObserver.isCompleted()).isFalse();
            assertThat(testObserver.hasError()).isTrue();
            assertThat(testObserver.getError()).isSameAs(testException);
        }

        @Test
        @DisplayName("Should throw NPE for null ObservableOnSubscribe")
        void shouldThrowNpeForNullSource() {
            // When & Then
            assertThatThrownBy(() -> Observable.create(null))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("ObservableOnSubscribe cannot be null");
        }

        @Test
        @DisplayName("Should handle exception in ObservableOnSubscribe")
        void shouldHandleExceptionInObservableOnSubscribe() {
            // Given
            RuntimeException testException = new RuntimeException("Source exception");
            Observable<String> observable = Observable.create(emitter -> {
                throw testException;
            });

            // When
            observable.subscribe(testObserver);

            // Then
            assertThat(testObserver.hasError()).isTrue();
            assertThat(testObserver.getError()).isSameAs(testException);
        }
    }

    @Nested
    @DisplayName("Just Method Tests")
    class JustMethodTests {

        @Test
        @DisplayName("Should emit single value with just()")
        void shouldEmitSingleValueWithJust() {
            // Given
            Observable<String> observable = Observable.just("Test");

            // When
            observable.subscribe(testObserver);

            // Then
            assertThat(testObserver.getValues()).containsExactly("Test");
            assertThat(testObserver.isCompleted()).isTrue();
        }

        @Test
        @DisplayName("Should emit multiple values with just()")
        void shouldEmitMultipleValuesWithJust() {
            // Given
            Observable<Integer> observable = Observable.just(1, 2, 3, 4, 5);
            TestObserver<Integer> intObserver = new TestObserver<>();

            // When
            observable.subscribe(intObserver);

            // Then
            assertThat(intObserver.getValues()).containsExactly(1, 2, 3, 4, 5);
            assertThat(intObserver.isCompleted()).isTrue();
        }

        @Test
        @DisplayName("Should throw NPE for null array")
        void shouldThrowNpeForNullArray() {
            // When & Then
            assertThatThrownBy(() -> Observable.just((String[]) null))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("Items array cannot be null");
        }
    }

    @Nested
    @DisplayName("Empty Observable Tests")
    class EmptyObservableTests {

        @Test
        @DisplayName("Should complete immediately without emitting values")
        void shouldCompleteImmediatelyWithoutEmittingValues() {
            // Given
            Observable<String> observable = Observable.empty();

            // When
            observable.subscribe(testObserver);

            // Then
            assertThat(testObserver.getValues()).isEmpty();
            assertThat(testObserver.isCompleted()).isTrue();
            assertThat(testObserver.hasError()).isFalse();
        }
    }

    @Nested
    @DisplayName("Subscribe Method Tests")
    class SubscribeMethodTests {

        @Test
        @DisplayName("Should throw NPE for null observer")
        void shouldThrowNpeForNullObserver() {
            // Given
            Observable<String> observable = Observable.just("test");

            // When & Then
            assertThatThrownBy(() -> observable.subscribe((Observer<String>) null))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("Observer cannot be null");
        }

        @Test
        @DisplayName("Should call onSubscribe before emitting values")
        void shouldCallOnSubscribeBeforeEmittingValues() {
            // Given
            Observable<String> observable = Observable.just("test");

            // When
            observable.subscribe(mockObserver);

            // Then
            verify(mockObserver).onSubscribe(any(Disposable.class));
            verify(mockObserver).onNext("test");
            verify(mockObserver).onComplete();
            verifyNoMoreInteractions(mockObserver);
        }
    }

    @Nested
    @DisplayName("Disposable Tests")
    class DisposableTests {

        @Test
        @DisplayName("Should stop emitting when disposed")
        void shouldStopEmittingWhenDisposed() {
            // Given
            AtomicBoolean disposed = new AtomicBoolean(false);
            Observable<Integer> observable = Observable.create(emitter -> {
                for (int i = 1; i <= 10; i++) {
                    if (emitter.isDisposed()) {
                        return;
                    }
                    emitter.onNext(i);
                    if (i == 3) {
                        disposed.set(true);
                    }
                }
                emitter.onComplete();
            });

            TestObserver<Integer> observer = new TestObserver<Integer>() {
                @Override
                public void onNext(Integer item) {
                    super.onNext(item);
                    if (disposed.get()) {
                        getDisposable().dispose();
                    }
                }
            };

            // When
            observable.subscribe(observer);

            // Then
            assertThat(observer.getValues()).containsExactly(1, 2, 3);
            assertThat(observer.isCompleted()).isFalse();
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