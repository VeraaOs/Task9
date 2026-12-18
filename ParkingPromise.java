import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;

interface Task<T> { 
    T run();
}

interface Future<T> {
    T await();
    boolean isComplete();

    static <T> Future<T> apply(Task<T> task) { // запустить задачу
        ParkingPromise<T> promise = new ParkingPromise<>();
        Thread thread = new Thread(new Runnable() {
            public void run() {
                T result = task.run();
                promise.complete(result);
            }
        });
        thread.start();
        return promise.toFuture();
    }
}

interface Promise<T> {
    T get();
    void complete(T value);
    Future<T> toFuture();
}

public class ParkingPromise<T> implements Promise<T>, Future<T> {

    private static final class SpinLock {
        private final AtomicBoolean busy = new AtomicBoolean();

        void lock() {
            while (!busy.compareAndSet(false, true)) {
                Thread.onSpinWait();
            }
        }

        void unlock() {
            busy.set(false);
        }
    }

    private static final class Node {
        final Thread thread;
        volatile boolean ready;

        Node(Thread thread) {
            this.thread = thread;
        }
    }

    private final SpinLock spin = new SpinLock();
    private final ArrayDeque<Node> queue = new ArrayDeque<>();
    private T result;
    private volatile boolean done;

    public void complete(T value) {
        List<Thread> wake = new ArrayList<>();
        spin.lock();
        try {
            if (done) {
                throw new IllegalStateException("обещание уже выполнено");
            }
            result = value;
            done = true;
            for (Node node : queue) {
                node.ready = true;
                wake.add(node.thread);
            }
            queue.clear();
        } finally {
            spin.unlock();
        }
        for (Thread t : wake) {
            LockSupport.unpark(t);
        }
    }

    public T get() {
        Node me = new Node(Thread.currentThread());

        spin.lock();
        try {
            if (!done) {
                queue.addLast(me);
            } else {
                me.ready = true;
            }
        } finally {
            spin.unlock();
        }

        while (!me.ready) { // volatile-чтение
            LockSupport.park();
        }
        return result;
    }

    public T await() {
        return get();
    }

    public boolean isComplete() {
        return done;
    }

    public Future<T> toFuture() {
        return this;
    }

    private static void check(boolean cond, String msg) {
        if (!cond) {
            throw new AssertionError(msg);
        }
    }

    public static void main(String[] args) throws Exception {
        final ParkingPromise<String> promise = new ParkingPromise<>();
        final int threads = 3;
        final boolean[] wrong = new boolean[threads];

        List<Thread> list = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            final int id = t;
            Thread thread = new Thread(new Runnable() {
                public void run() {
                    String value = promise.get();
                    if (!"ответ".equals(value)) {
                        wrong[id] = true;
                    }
                }
            });
            list.add(thread);
            thread.start();
        }

        Thread.sleep(300);
        for (Thread thread : list) {
            check(thread.isAlive(), "поток не дождался complete()");
        }
        check(!promise.isComplete(), "до complete() значения ещё нет");

        promise.complete("ответ");

        for (Thread thread : list) {
            thread.join(5000);
            check(!thread.isAlive(), "поток не дождался результата");
        }

        for (int i = 0; i < threads; i++) {
            check(!wrong[i], "кто-то получил неверный результат");
        }
        check(promise.isComplete(), "флаг завершения должен быть выставлен");

        System.out.println("OK: трое ожидающих получили результат");
    }
}
