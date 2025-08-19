package by.alexdedul.project.batching_sink;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class DefaultBatchingSinkTest {
    static final class CapturingDownstream<T> implements BatchingSink.Downstream<T> {
        private final List<List<T>> batches = Collections.synchronizedList(new ArrayList<>());

        @Override
        public void flush(List<T> batch) {
            // эмулируем I/O работу
            batches.add(List.copyOf(batch));
        }

        List<List<T>> batches() { return batches; }
        int totalItems() { return batches.stream().mapToInt(List::size).sum(); }
    }

    private DefaultBatchingSink<Integer> sink;
    private CapturingDownstream<Integer> ds;

    @AfterEach
    void tearDown() {
        if (sink != null) sink.stop();
    }

    @Test
    void flushBySize() throws Exception {
        ds = new CapturingDownstream<>();
        sink = new DefaultBatchingSink<>(3, Duration.ofSeconds(5), 100, ds, Clock.systemUTC());
        sink.start();

        sink.submit(1);
        sink.submit(2);
        sink.submit(3); // триггер размера

        // чуть ждём флаш
        TimeUnit.MILLISECONDS.sleep(100);

        assertEquals(1, ds.batches().size());
        assertEquals(3, ds.totalItems());
        assertEquals(3, sink.metrics().flushed());
        assertEquals(3, sink.metrics().accepted());
    }

    @Test
    void flushByTime() throws Exception {
        ds = new CapturingDownstream<>();
        sink = new DefaultBatchingSink<>(10, Duration.ofMillis(150), 100, ds, Clock.systemUTC());
        sink.start();

        sink.submit(42);
        sink.submit(43);

        // ждём > maxWait
        TimeUnit.MILLISECONDS.sleep(250);

        assertEquals(1, ds.batches().size());
        assertEquals(2, ds.totalItems());
        assertEquals(2, sink.metrics().flushed());
    }

    @Test
    void backpressureRejectsWhenFull() throws Exception {
        ds = new CapturingDownstream<>();
        // batch size большой, таймер длинный — чтобы не срабатывал флаш и буфер не освобождался
        sink = new DefaultBatchingSink<>(10, Duration.ofSeconds(10), 2, ds, Clock.systemUTC());
        sink.start();

        assertDoesNotThrow(() -> sink.submit(1).join());
        assertDoesNotThrow(() -> sink.submit(2).join());

        // третий элемент должен быть отклонён семафором
        var ex = assertThrows(CompletionException.class, () -> sink.submit(3).join());
        assertTrue(ex.getCause() instanceof RejectedExecutionException);
        assertEquals(1, sink.metrics().rejected());
    }

    @Test
    void stopFlushesTail() throws Exception {
        ds = new CapturingDownstream<>();
        sink = new DefaultBatchingSink<>(5, Duration.ofSeconds(10), 10, ds, Clock.systemUTC());
        sink.start();

        sink.submit(10);
        sink.submit(20); // не достигли размера и таймер длинный — без stop() не ушло бы

        sink.stop();
        // дадим время флашеру закончить
        TimeUnit.MILLISECONDS.sleep(100);

        assertEquals(1, ds.batches().size());
        assertEquals(2, ds.totalItems());
        assertEquals(2, sink.metrics().flushed());
    }

}