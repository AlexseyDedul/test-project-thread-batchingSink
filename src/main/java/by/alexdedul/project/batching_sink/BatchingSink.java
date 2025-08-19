package by.alexdedul.project.batching_sink;

import java.util.List;
import java.util.concurrent.CompletableFuture;

public interface BatchingSink<T> extends AutoCloseable {
    CompletableFuture<T> submit(T item);

    void start();
    void stop();
    @Override
    default void close() throws Exception{ stop(); }

    Metrics metrics();

    interface Downstream<T> {
        void flush(List<T> batch) throws Exception;
    }

    interface Metrics {
        long accepted();
        long rejected();
        long flushed();
        long batched();
    }
}
