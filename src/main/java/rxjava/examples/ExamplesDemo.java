package rxjava.examples;

import rxjava.core.Observable;
import rxjava.core.Observer;
import rxjava.core.Disposable;
import rxjava.schedulers.Schedulers;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public class ExamplesDemo {

    public static void main(String[] args) {
        System.out.println("=== Custom RxJava Examples Demo ===\n");

        try {
            // Базовые примеры
            basicObservableExample();
            operatorsExample();
            schedulersExample();
            errorHandlingExample();
            
            // Комплексные примеры
            dataProcessingPipelineExample();
            concurrentProcessingExample();

            System.out.println("\n=== Demo completed ===");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.err.println("Demo was interrupted");
        }
    }

    private static void basicObservableExample() throws InterruptedException {
        System.out.println("1. Basic Observable Example:");
        
        CountDownLatch latch = new CountDownLatch(1);

        // Создание Observable с пользовательской логикой
        Observable<String> observable = Observable.create(emitter -> {
            emitter.onNext("Hello");
            emitter.onNext("RxJava");
            emitter.onNext("World");
            emitter.onComplete();
        });

        // Подписка с Observer
        observable.subscribe(new Observer<String>() {
            @Override
            public void onSubscribe(Disposable disposable) {
                System.out.println("  Subscribed!");
            }

            @Override
            public void onNext(String item) {
                System.out.println("  Received: " + item);
            }

            @Override
            public void onError(Throwable throwable) {
                System.out.println("  Error: " + throwable.getMessage());
                latch.countDown();
            }

            @Override
            public void onComplete() {
                System.out.println("  Completed!");
                latch.countDown();
            }
        });

        latch.await(1, TimeUnit.SECONDS);
        System.out.println();
    }

    private static void operatorsExample() throws InterruptedException {
        System.out.println("2. Operators Example:");
        
        CountDownLatch latch = new CountDownLatch(1);

        Observable.just(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
            .filter(x -> x % 2 == 0)                    // Только четные числа
            .map(x -> x * x)                           // Квадрат числа
            .map(x -> "Square: " + x)                  // Преобразование в строку
            .subscribe(new SimpleObserver<>("  ", latch));

        latch.await(1, TimeUnit.SECONDS);
        System.out.println();
    }

    private static void schedulersExample() throws InterruptedException {
        System.out.println("3. Schedulers Example:");
        
        CountDownLatch latch = new CountDownLatch(1);

        // Симуляция чтения данных из базы данных
        Observable<String> databaseQuery = Observable.create(emitter -> {
            System.out.println("  Database query running on: " + 
                Thread.currentThread().getName());
            
            // Симуляция медленного запроса
            Thread.sleep(100);
            emitter.onNext("User data from DB");
            emitter.onComplete();
        });

        databaseQuery
            .subscribeOn(Schedulers.io())                    // Запрос к БД в I/O потоке
            .map(data -> {
                System.out.println("  Data processing on: " + 
                    Thread.currentThread().getName());
                return data.toUpperCase();
            })
            .observeOn(Schedulers.computation())             // Обработка в computation потоке
            .subscribe(new SimpleObserver<>("  Result: ", latch));

        latch.await(2, TimeUnit.SECONDS);
        System.out.println();
    }

    private static void errorHandlingExample() throws InterruptedException {
        System.out.println("4. Error Handling Example:");
        
        CountDownLatch latch = new CountDownLatch(1);

        Observable.just("valid", "error", "data")
            .map(item -> {
                if (item.equals("error")) {
                    throw new RuntimeException("Something went wrong with: " + item);
                }
                return item.toUpperCase();
            })
            .subscribe(new Observer<String>() {
                @Override
                public void onSubscribe(Disposable disposable) {
                    System.out.println("  Starting error handling demo...");
                }

                @Override
                public void onNext(String item) {
                    System.out.println("  Processed: " + item);
                }

                @Override
                public void onError(Throwable throwable) {
                    System.out.println("  Caught error: " + throwable.getMessage());
                    latch.countDown();
                }

                @Override
                public void onComplete() {
                    System.out.println("  Completed without errors");
                    latch.countDown();
                }
            });

        latch.await(1, TimeUnit.SECONDS);
        System.out.println();
    }

    private static void dataProcessingPipelineExample() throws InterruptedException {
        System.out.println("5. Data Processing Pipeline with FlatMap:");
        
        CountDownLatch latch = new CountDownLatch(1);

        // Симуляция получения списка пользователей
        Observable<String> userIds = Observable.just("user1", "user2", "user3");

        userIds
            .subscribeOn(Schedulers.io())
            .flatMap(userId -> {
                // Симуляция получения данных пользователя
                return Observable.<String>create(emitter -> {
                    System.out.println("  Loading data for " + userId + 
                        " on thread: " + Thread.currentThread().getName());
                    Thread.sleep(50); // Симуляция сетевого запроса
                    emitter.onNext(userId + "_profile");
                    emitter.onNext(userId + "_settings");
                    emitter.onComplete();
                });
            })
            .filter(data -> data.contains("profile"))        // Только профили
            .map(String::toUpperCase)                        // В верхний регистр
            .observeOn(Schedulers.computation())
            .subscribe(new SimpleObserver<>("  Loaded: ", latch));

        latch.await(3, TimeUnit.SECONDS);
        System.out.println();
    }

    private static void concurrentProcessingExample() throws InterruptedException {
        System.out.println("6. Concurrent Processing Example:");
        
        CountDownLatch latch = new CountDownLatch(3);

        // Запуск нескольких параллельных задач
        for (int i = 1; i <= 3; i++) {
            final int taskId = i;
            
            Observable.<String>create(emitter -> {
                System.out.println("  Task " + taskId + " started on: " + 
                    Thread.currentThread().getName());
                
                // Разное время выполнения для демонстрации асинхронности
                Thread.sleep(taskId * 100);
                
                emitter.onNext("Task " + taskId + " result");
                emitter.onComplete();
            })
            .subscribeOn(Schedulers.computation())
            .observeOn(Schedulers.single())  // Все результаты в одном потоке
            .subscribe(new Observer<String>() {
                @Override
                public void onSubscribe(Disposable disposable) {
                    // Подписка выполнена
                }

                @Override
                public void onNext(String item) {
                    System.out.println("  Completed: " + item + 
                        " on thread: " + Thread.currentThread().getName());
                }

                @Override
                public void onError(Throwable throwable) {
                    System.out.println("  Task " + taskId + " failed: " + throwable.getMessage());
                    latch.countDown();
                }

                @Override
                public void onComplete() {
                    latch.countDown();
                }
            });
        }

        latch.await(5, TimeUnit.SECONDS);
        System.out.println();
    }

    private static class SimpleObserver<T> implements Observer<T> {
        private final String prefix;
        private final CountDownLatch latch;

        public SimpleObserver(String prefix, CountDownLatch latch) {
            this.prefix = prefix;
            this.latch = latch;
        }

        @Override
        public void onSubscribe(Disposable disposable) {
        }

        @Override
        public void onNext(T item) {
            System.out.println(prefix + item);
        }

        @Override
        public void onError(Throwable throwable) {
            System.out.println(prefix + "Error: " + throwable.getMessage());
            latch.countDown();
        }

        @Override
        public void onComplete() {
            latch.countDown();
        }
    }
}