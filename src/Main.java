import java.util.concurrent.atomic.AtomicInteger;

public class Main {
    private static final int TASK_COUNT = 1_000_000;
    private static final int THREAD_COUNT = 3;
    private static final int QUEUE_CAPACITY = 4096;
    private static final int PAUSE_MILLIS = 1000;

    // Запускает две партии задач и выводит общий результат.
    public static void main(String[] args) throws InterruptedException {
        // Каждая задача обеих партий увеличивает этот общий счётчик на единицу.
        AtomicInteger counter = new AtomicInteger();
        ThreadPool pool = new ThreadPool(THREAD_COUNT, QUEUE_CAPACITY);
        System.out.printf("Потоков: %d. Лимит очереди: %d. Всего задач: %d%n",
                THREAD_COUNT, QUEUE_CAPACITY, TASK_COUNT);
        long elapsed; // Суммарное время обеих партий в наносекундах без паузы.
        try {
            elapsed = runBatch(pool, counter, 0, TASK_COUNT / 2);
            System.out.printf("Пауза %d мс. Потоки ждут новых задач.%n", PAUSE_MILLIS);
            Thread.sleep(PAUSE_MILLIS);
            elapsed += runBatch(pool, counter, TASK_COUNT / 2, TASK_COUNT);
        } finally {
            pool.shutdown();
        }

        System.out.printf("Итоговое значение счётчика: %d%n", counter.get());
        System.out.printf("Отправка и выполнение без паузы: %.3f с%n", elapsed / 1e9);
    }

    /**
     * Отправляет партию задач и ждёт завершения всех задач.
     * Партии должны идти подряд с индекса 0, так как статистика накопительная.
     *
     * @param pool пул, который выполняет обе партии
     * @param counter общий счётчик, который увеличивают задачи
     * @param from индекс первой задачи включительно
     * @param to верхняя граница диапазона, не включается в партию
     * @return время отправки и выполнения партии в наносекундах
     * @throws InterruptedException если поток прервали при отправке или ожидании
     * @throws IllegalStateException если число завершённых задач не совпало с ожидаемым
     *         или хотя бы одна задача завершилась с ошибкой
     */
    private static long runBatch(ThreadPool pool, AtomicInteger counter, int from, int to)
            throws InterruptedException {
        long start = System.nanoTime();
        for (int i = from; i < to; i++) {
            pool.execute(counter::incrementAndGet);
        }
        pool.awaitIdle();
        long elapsed = System.nanoTime() - start;
        System.out.printf("Задачи %d–%d завершены за %.3f с%n", from + 1, to, elapsed / 1e9);
        ThreadPool.Stats stats = pool.stats();
        System.out.printf("Всего завершено: %d, ошибок: %d, в очереди: %d, выполняется: %d%n",
                stats.completed(), stats.failed(), stats.queued(), stats.active());
        if (stats.completed() != to || stats.failed() != 0) {
            throw new IllegalStateException("Ошибка выполнения партии");
        }
        return elapsed;
    }
}
