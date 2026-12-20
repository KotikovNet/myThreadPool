import java.util.ArrayDeque;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

public final class ThreadPool {
    /**
     * Статистика на момент вызова {@link ThreadPool#stats()}.
     *
     * @param active число задач, которые потоки уже взяли, но ещё не завершили
     * @param queued число задач, ожидающих в очереди
     * @param completed число завершённых задач с момента создания пула, включая ошибки
     * @param failed сколько из завершённых задач закончилось с ошибкой
     */
    public record Stats(int active, int queued, long completed, long failed) {}

    private final Thread[] workers;
    private final int capacity; // Лимит очереди без учёта выполняемых задач.
    // Очередь, счётчики и флаг закрытия защищены одним монитором.
    private final ArrayDeque<Runnable> queue = new ArrayDeque<>();
    private boolean closed; // Приём закрыт, но ранее принятые задачи ещё могут выполняться.
    private int active; // Задачи между извлечением из очереди и обновлением статистики.
    private long completed; // Все завершённые задачи, включая неудачные.
    private long failed; // Часть completed, завершившаяся с ошибкой.

    // Создаёт пул с очередью на 4096 задач.
    public ThreadPool(int size) {
        this(size, 4096);
    }

    // Задаёт лимит очереди и запускает указанное число рабочих потоков.
    public ThreadPool(int size, int capacity) {
        if (size <= 0 || capacity <= 0) {
            throw new IllegalArgumentException("Число потоков и размер очереди должны быть положительными");
        }
        this.capacity = capacity;
        workers = new Thread[size];
        for (int i = 0; i < size; i++) {
            workers[i] = new Thread(this::work, "Поток-" + (i + 1));
        }
        for (Thread worker : workers) {
            worker.start();
        }
    }

    /**
     * Ставит задачу в очередь. Если очередь полна, внешний отправитель ждёт места.
     * Вызов возвращается после постановки задачи, не дожидаясь её выполнения.
     *
     * @param task задача для рабочего потока
     * @throws NullPointerException если задача равна {@code null}
     * @throws IllegalStateException если пул закрыт или его рабочий поток
     *         пытается добавить задачу в полную очередь
     * @throws InterruptedException если отправителя прервали во время ожидания
     */
    public void execute(Runnable task) throws InterruptedException {
        Objects.requireNonNull(task, "Задача не задана");
        synchronized (queue) {
            while (!closed && queue.size() == capacity) {
                // Если все рабочие потоки будут ждать места, очередь никто не освободит.
                checkExternalCaller();
                queue.wait();
            }
            if (closed) {
                throw new IllegalStateException("Пул закрыт");
            }
            queue.addLast(task);
            if (queue.size() == 1) {
                queue.notifyAll();
            }
        }
    }

    /**
     * Ждёт задачу и под одной блокировкой переносит её из очереди в число активных.
     * Благодаря этому {@link #awaitIdle()} не пропустит уже взятую задачу.
     *
     * @return первая задача очереди или {@code null}, если пул закрыт и очередь пуста
     * @throws InterruptedException если рабочий поток прервали во время ожидания
     */
    private Runnable take() throws InterruptedException {
        synchronized (queue) {
            while (queue.isEmpty() && !closed) {
                queue.wait();
            }
            if (queue.isEmpty()) {
                return null; // Пул закрыт, принятых задач больше нет.
            }
            Runnable task = queue.removeFirst();
            active++;
            if (queue.size() == capacity - 1) {
                queue.notifyAll(); // В полной очереди появилось место.
            }
            return task;
        }
    }

    /**
     * Выполняет задачи вне блокировки очереди до её опустошения после закрытия пула.
     * После {@link RuntimeException} или {@link AssertionError} учитывает ошибку
     * и переходит к следующей задаче.
     */
    private void work() {
        while (true) {
            Runnable task;
            try {
                task = take();
            } catch (InterruptedException ignored) {
                // Остановкой управляет shutdown(). Повторно проверяем очередь.
                continue;
            }
            if (task == null) {
                return;
            }

            // Выполняем задачу без блокировки очереди.
            boolean success = false;
            try {
                Thread.interrupted(); // Сбрасываем флаг прерывания от предыдущей задачи.
                task.run();
                success = true;
            } catch (RuntimeException | AssertionError e) {
                e.printStackTrace();
            } finally {
                synchronized (queue) {
                    active--;
                    completed++;
                    if (!success) {
                        failed++;
                    }
                    if (isIdle()) {
                        queue.notifyAll();
                    }
                }
            }
        }
    }

    /**
     * Проверяет состояние пула. Вызывающий поток должен удерживать монитор очереди.
     *
     * @return {@code true}, если очередь пуста и нет выполняемых задач
     */
    private boolean isIdle() {
        return queue.isEmpty() && active == 0;
    }

    /**
     * Ждёт, пока очередь опустеет и все выполняемые задачи завершатся.
     * Пул остаётся открытым, поэтому новые задачи могут продлить ожидание.
     *
     * @throws IllegalStateException если метод вызвал рабочий поток этого пула
     * @throws InterruptedException если ожидающий поток прервали
     */
    public void awaitIdle() throws InterruptedException {
        checkExternalCaller();
        synchronized (queue) {
            while (!isIdle()) {
                queue.wait();
            }
        }
    }

    /**
     * Ограничивает время ожидания простоя пула. По истечении времени задачи продолжают работу.
     *
     * @param timeoutMillis время ожидания в миллисекундах, 0 для проверки без ожидания
     * @return {@code true}, если пул свободен, или {@code false}, если время ожидания истекло
     * @throws IllegalArgumentException если время ожидания отрицательное
     * @throws IllegalStateException если метод вызвал рабочий поток этого пула
     * @throws InterruptedException если ожидающий поток прервали
     */
    public boolean awaitIdle(long timeoutMillis) throws InterruptedException {
        checkExternalCaller();
        if (timeoutMillis < 0) {
            throw new IllegalArgumentException("Отрицательный таймаут");
        }
        // Для сравнения с System.nanoTime() переводим миллисекунды в наносекунды.
        long timeout = TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        long start = System.nanoTime();
        synchronized (queue) {
            while (!isIdle()) {
                // Пробуждения при изменении очереди не продлевают таймаут.
                long remaining = timeout - (System.nanoTime() - start);
                if (remaining <= 0) {
                    return false;
                }
                TimeUnit.NANOSECONDS.timedWait(queue, remaining);
            }
            return true;
        }
    }

    // Возвращает снимок статистики пула.
    public Stats stats() {
        synchronized (queue) {
            return new Stats(active, queue.size(), completed, failed);
        }
    }

    /**
     * Закрывает приём задач и ждёт, пока рабочие потоки обработают очередь и завершатся.
     *
     * @throws IllegalStateException если метод вызвал рабочий поток этого пула
     * @throws InterruptedException если ожидание прервали. Приём задач останется закрытым
     */
    public void shutdown() throws InterruptedException {
        checkExternalCaller();
        synchronized (queue) {
            closed = true;
            queue.notifyAll();
        }
        for (Thread worker : workers) {
            worker.join();
        }
    }

    /**
     * Проверяет, что вызывающий поток не работает в этом пуле.
     * Иначе он может ждать собственного завершения или места в очереди,
     * которое некому освободить.
     *
     * @throws IllegalStateException если вызов сделан из рабочего потока этого пула
     */
    private void checkExternalCaller() {
        for (Thread worker : workers) {
            if (Thread.currentThread() == worker) {
                throw new IllegalStateException("Рабочий поток не может ждать собственный пул");
            }
        }
    }
}
