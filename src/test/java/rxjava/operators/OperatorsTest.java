package rxjava.operators;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import rxjava.core.Observable;
import rxjava.core.Observer;
import rxjava.core.Disposable;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.*;

@DisplayName("Operators Tests")
class OperatorsTest {

    private TestObserver<String> stringObserver;
    private TestObserver<Integer> integerObserver;

    @BeforeEach
    void setUp() {
        stringObserver = new TestObserver<>();
        integerObserver = new TestObserver<>();
    }

    @Nested
    @DisplayName("Map Operator Tests")
    class MapOperatorTests {

        @Test
        @DisplayName("Should transform elements with map operator")
        void shouldTransformElementsWithMap() {
            // Given
            Observable<Integer> source = Observable.just(1, 2, 3, 4, 5);

            // When
            source.map(x -> x * 2)
                  .map(x -> "Number: " + x)
                  .subscribe(stringObserver);

            // Then
            assertThat(stringObserver.getValues())
                    .containsExactly("Number: 2", "Number: 4", "Number: 6", "Number: 8", "Number: 10");
            assertThat(stringObserver.isCompleted()).isTrue();
        }

        @Test
        @DisplayName("Should handle empty source in map")
        void shouldHandleEmptySourceInMap() {
            // Given
            Observable<Integer> empty = Observable.empty();

            // When
            empty.map(x -> x * 2).subscribe(integerObserver);

            // Then
            assertThat(integerObserver.getValues()).isEmpty();
            assertThat(integerObserver.isCompleted()).isTrue();
        }

        @Test
        @DisplayName("Should propagate errors in map")
        void shouldPropagateErrorsInMap() {
            // Given
            RuntimeException testException = new RuntimeException("Test error");
            Observable<Integer> errorSource = Observable.create(emitter -> {
                emitter.onNext(1);
                emitter.onError(testException);
            });

            // When
            errorSource.map(x -> x * 2).subscribe(integerObserver);

            // Then
            assertThat(integerObserver.getValues()).containsExactly(2);
            assertThat(integerObserver.hasError()).isTrue();
            assertThat(integerObserver.getError()).isSameAs(testException);
        }

        @Test
        @DisplayName("Should handle exceptions in mapper function")
        void shouldHandleExceptionsInMapperFunction() {
            // Given
            Observable<Integer> source = Observable.just(1, 2, 3);

            // When
            source.map(x -> {
                if (x == 2) {
                    throw new RuntimeException("Mapper exception");
                }
                return x * 2;
            }).subscribe(integerObserver);

            // Then
            assertThat(integerObserver.getValues()).containsExactly(2);
            assertThat(integerObserver.hasError()).isTrue();
            assertThat(integerObserver.getError()).hasMessage("Mapper exception");
        }

        @Test
        @DisplayName("Should throw NPE for null mapper")
        void shouldThrowNpeForNullMapper() {
            // Given
            Observable<Integer> source = Observable.just(1);

            // When & Then
            assertThatThrownBy(() -> source.map(null))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("Mapper function cannot be null");
        }
    }

    @Nested
    @DisplayName("Filter Operator Tests")
    class FilterOperatorTests {

        @Test
        @DisplayName("Should filter elements with predicate")
        void shouldFilterElementsWithPredicate() {
            // Given
            Observable<Integer> source = Observable.just(1, 2, 3, 4, 5, 6);

            // When
            source.filter(x -> x % 2 == 0).subscribe(integerObserver);

            // Then
            assertThat(integerObserver.getValues()).containsExactly(2, 4, 6);
            assertThat(integerObserver.isCompleted()).isTrue();
        }

        @Test
        @DisplayName("Should filter all elements if predicate never matches")
        void shouldFilterAllElementsIfPredicateNeverMatches() {
            // Given
            Observable<Integer> source = Observable.just(1, 3, 5, 7);

            // When
            source.filter(x -> x % 2 == 0).subscribe(integerObserver);

            // Then
            assertThat(integerObserver.getValues()).isEmpty();
            assertThat(integerObserver.isCompleted()).isTrue();
        }

        @Test
        @DisplayName("Should pass all elements if predicate always matches")
        void shouldPassAllElementsIfPredicateAlwaysMatches() {
            // Given
            Observable<Integer> source = Observable.just(2, 4, 6, 8);

            // When
            source.filter(x -> x % 2 == 0).subscribe(integerObserver);

            // Then
            assertThat(integerObserver.getValues()).containsExactly(2, 4, 6, 8);
            assertThat(integerObserver.isCompleted()).isTrue();
        }

        @Test
        @DisplayName("Should handle exceptions in predicate")
        void shouldHandleExceptionsInPredicate() {
            // Given
            Observable<Integer> source = Observable.just(1, 2, 3);

            // When
            source.filter(x -> {
                if (x == 2) {
                    throw new RuntimeException("Predicate exception");
                }
                return x > 0;
            }).subscribe(integerObserver);

            // Then
            assertThat(integerObserver.getValues()).containsExactly(1);
            assertThat(integerObserver.hasError()).isTrue();
            assertThat(integerObserver.getError()).hasMessage("Predicate exception");
        }

        @Test
        @DisplayName("Should throw NPE for null predicate")
        void shouldThrowNpeForNullPredicate() {
            // Given
            Observable<Integer> source = Observable.just(1);

            // When & Then
            assertThatThrownBy(() -> source.filter(null))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("Predicate cannot be null");
        }
    }

    @Nested
    @DisplayName("FlatMap Operator Tests")
    class FlatMapOperatorTests {

        @Test
        @DisplayName("Should flatten multiple observables")
        void shouldFlattenMultipleObservables() {
            // Given
            Observable<Integer> source = Observable.just(1, 2, 3);

            // When
            source.flatMap(x -> Observable.just(x, x * 10))
                  .subscribe(integerObserver);

            // Then
            assertThat(integerObserver.getValues()).contains(1, 10, 2, 20, 3, 30);
            assertThat(integerObserver.isCompleted()).isTrue();
        }

        @Test
        @DisplayName("Should handle empty inner observables")
        void shouldHandleEmptyInnerObservables() {
            // Given
            Observable<Integer> source = Observable.just(1, 2, 3);

            // When
            source.flatMap(x -> x == 2 ? Observable.empty() : Observable.just(x))
                  .subscribe(integerObserver);

            // Then
            assertThat(integerObserver.getValues()).containsExactly(1, 3);
            assertThat(integerObserver.isCompleted()).isTrue();
        }

        @Test
        @DisplayName("Should handle errors in inner observables")
        void shouldHandleErrorsInInnerObservables() {
            // Given
            RuntimeException testException = new RuntimeException("Inner error");
            Observable<Integer> source = Observable.just(1, 2, 3);

            // When
            source.flatMap(x -> {
                if (x == 2) {
                    return Observable.create(emitter -> emitter.onError(testException));
                }
                return Observable.just(x);
            }).subscribe(integerObserver);

            // Then
            assertThat(integerObserver.getValues()).containsExactly(1);
            assertThat(integerObserver.hasError()).isTrue();
            assertThat(integerObserver.getError()).isSameAs(testException);
        }

        @Test
        @DisplayName("Should handle null observable from mapper")
        void shouldHandleNullObservableFromMapper() {
            // Given
            Observable<Integer> source = Observable.just(1);

            // When
            source.flatMap(x -> (Observable<Integer>) null).subscribe(integerObserver);

            // Then
            assertThat(integerObserver.hasError()).isTrue();
            assertThat(integerObserver.getError())
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("Mapper function returned null Observable");
        }

        @Test
        @DisplayName("Should throw NPE for null mapper function")
        void shouldThrowNpeForNullMapperFunction() {
            // Given
            Observable<Integer> source = Observable.just(1);

            // When & Then
            assertThatThrownBy(() -> source.flatMap(null))
                    .isInstanceOf(NullPointerException.class)
                    .hasMessage("Mapper function cannot be null");
        }
    }

    @Nested
    @DisplayName("Chained Operators Tests")
    class ChainedOperatorsTests {

        @Test
        @DisplayName("Should work with chained operators")
        void shouldWorkWithChainedOperators() {
            // Given
            Observable<String> source = Observable.just("apple", "banana", "cherry", "date");

            // When
            source.filter(s -> s.length() > 4)
                  .map(String::toUpperCase)
                  .flatMap(s -> Observable.just(s, s.length()))
                  .subscribe(new TestObserver<Object>() {
                      List<Object> results = new ArrayList<>();

                      @Override
                      public void onNext(Object item) {
                          results.add(item);
                      }

                      @Override
                      public void onComplete() {
                          super.onComplete();
                          // Проверяем результаты
                          assertThat(results).contains("APPLE", 5, "BANANA", 6, "CHERRY", 6);
                      }
                  });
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