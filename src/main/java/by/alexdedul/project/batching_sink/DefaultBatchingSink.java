package by.alexdedul.project.batching_sink;

import java.time.Clock;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

public class DefaultBatchingSink<T> implements BatchingSink<T> {

    private final int maxBatchSize;
    private final long maxWaitMillis;
    private final int capacity;
    private final Downstream<T> downstream;
    private final Clock clock;

    // buffer
    private final Deque<T> buffer = new ArrayDeque<>();
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition needFlush = lock.newCondition();

    // limitation capacity of buffer
    private final Semaphore permits;

    private final ScheduledExecutorService timer =
            Executors.newSingleThreadScheduledExecutor(runnable -> {
                Thread thread = new Thread(runnable, "batch-timer");
                thread.setDaemon(true);
                return thread;
            });

    private final ExecutorService flusher =
            Executors.newSingleThreadExecutor(runnable -> {
                Thread thread = new Thread(runnable, "batch-flusher");
                thread.setDaemon(true);
                return thread;
            });

    private volatile boolean started = false;

    private final AtomicLong accepted = new AtomicLong();
    private final AtomicLong flushed = new AtomicLong();
    private final AtomicLong rejected = new AtomicLong();
    private final AtomicLong batches = new AtomicLong();

    // control of flush time
    private volatile long lastFlushAt;

    public DefaultBatchingSink(int maxBatchSize,
                               Duration maxWait,
                               int capacity,
                               Downstream<T> downstream,
                               Clock clock) {
        if(maxBatchSize <= 0 || capacity <= 0) throw new IllegalArgumentException("maxBatchSize and capacity must be positive");
        this.maxBatchSize = maxBatchSize;
        this.maxWaitMillis = maxWait.toMillis();
        this.capacity = capacity;
        this.downstream = Objects.requireNonNull(downstream);
        this.clock = Objects.requireNonNull(clock);
        this.permits = new Semaphore(capacity, true);
    }

    public DefaultBatchingSink(int maxBatchSize,
                               Duration maxWait,
                               int capacity,
                               Downstream<T> downstream) {
        this(maxBatchSize, maxWait, capacity, downstream, Clock.systemUTC());
    }

    @Override
    public CompletableFuture<T> submit(T item) {
        if(!started) throw new IllegalStateException("Sink not started");
        Objects.requireNonNull(item);

        if(!this.permits.tryAcquire()) {
            rejected.incrementAndGet();
            CompletableFuture<T> future = new CompletableFuture<>();
            future.completeExceptionally(new RejectedExecutionException("Buffer is null"));
            return future;
        }

        lock.lock();
        try{
            buffer.addLast(item);
            accepted.incrementAndGet();
            // if we fill batch size - wakes up flasher
            if(buffer.size() >= maxBatchSize) {
                needFlush.signal();
            }
            return CompletableFuture.completedFuture(null);
        }finally {
            lock.unlock();
        }
    }

    @Override
    public void start() {
        if(started) return;
        started = true;
        lastFlushAt = clock.millis();

        timer.scheduleAtFixedRate(this::signalFlush, maxWaitMillis, maxWaitMillis, TimeUnit.MILLISECONDS);

        flusher.submit(() -> {
           while(started || !buffer.isEmpty()) {
               List<T> batch = tryMakeButch();
               if(!batch.isEmpty()) {
                   flushDownstream(batch);
                   continue;
               }
               awaitSignalOrTimeout();
           }
           List<T> tail = drainAll();
           if(!tail.isEmpty()) {
               flushDownstream(tail);
           }
           return null;
        });
    }

    @Override
    public void stop() {
        if(!started) return;

        started = false;
        signalFlush();
        timer.shutdownNow();
        flusher.shutdown();
        try{
            flusher.awaitTermination(5, TimeUnit.SECONDS);
        }catch(InterruptedException e){
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() throws Exception {
        BatchingSink.super.close();
    }

    @Override
    public Metrics metrics() {
        return new Metrics() {
            @Override
            public long accepted() {
                return accepted.get();
            }

            @Override
            public long rejected() {
                return rejected.get();
            }

            @Override
            public long flushed() {
                return flushed.get();
            }

            @Override
            public long batched() {
                return batches.get();
            }
        };
    }

    private void signalFlush(){
        lock.lock();
        try{
            needFlush.signal();
        } finally {
            lock.unlock();
        }
    }

    private List<T> tryMakeButch(){
        lock.lock();
        try{
            long now = clock.millis();
            boolean sizeTrigger = buffer.size() >= maxBatchSize;
            boolean timeTrigger = !buffer.isEmpty() && (now - lastFlushAt) >= maxWaitMillis;
            boolean stopTrigger = !started && !buffer.isEmpty();

            if(!sizeTrigger && !timeTrigger && !stopTrigger) return List.of();

            int toDrain = stopTrigger
                    ? buffer.size()
                    : (sizeTrigger
                    ? maxBatchSize : buffer.size());
            List<T> toDrainBuffer = new ArrayList<>(toDrain);

            for (int i = 0; i < toDrain && !buffer.isEmpty(); i++) {
                toDrainBuffer.add(buffer.removeFirst());
                permits.release();
            }

            lastFlushAt = now;
            return toDrainBuffer;
        }finally {
            lock.unlock();
        }
    }

    private void flushDownstream(List<T> batch){
        try{
            downstream.flush(batch);
            batches.incrementAndGet();
            flushed.addAndGet(batch.size());
        }catch(Exception e){

        }
    }

    private void awaitSignalOrTimeout(){
        lock.lock();
        try{
            needFlush.await(50, TimeUnit.MILLISECONDS);
        }catch(InterruptedException e){
            Thread.currentThread().interrupt();
        }finally {
            lock.unlock();
        }
    }

    private List<T> drainAll(){
        lock.lock();
        try{
            List<T> toDrain = new ArrayList<>(buffer.size());
            while (!buffer.isEmpty()){
                toDrain.add(buffer.removeFirst());
                permits.release();
            }
            lastFlushAt = clock.millis();
            return toDrain;
        }finally {
            lock.unlock();
        }
    }
}
