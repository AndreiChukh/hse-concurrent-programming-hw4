package edu.hse.concurrency.cache;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.LongSupplier;

public class AsyncCacheImpl<K, V> implements AsyncCache<K, V> {

    private final Object lock = new Object();
    private final Map<K, Entry> entries = new HashMap<>();
    private final CacheLoader<K, V> loader;
    private final LongSupplier nanoTime;
    private final long freshNanos;
    private final long lifetimeNanos;
    private final long timeoutNanos;
    private final ThreadPoolExecutor workers;
    private final ScheduledThreadPoolExecutor timer;
    private final ExecutorService notifications;
    private boolean closed;

    public AsyncCacheImpl(CacheConfig config, CacheLoader<K, V> loader) {
        this(config, loader, System::nanoTime);
    }

    public AsyncCacheImpl(CacheConfig config, CacheLoader<K, V> loader, LongSupplier nanoTime) {
        Objects.requireNonNull(config, "config");
        this.loader = Objects.requireNonNull(loader, "loader");
        this.nanoTime = Objects.requireNonNull(nanoTime, "nanoTime");
        freshNanos = config.freshTtl().toNanos();
        lifetimeNanos = freshNanos + config.staleTtl().toNanos();
        timeoutNanos = config.loadTimeout().toNanos();
        workers = new ThreadPoolExecutor(config.workers(), config.workers(), 0, TimeUnit.NANOSECONDS,
                new ArrayBlockingQueue<>(config.queueCapacity()),
                Thread.ofPlatform().daemon(true).name("cache-loader-", 0).factory(),
                new ThreadPoolExecutor.AbortPolicy());
        timer = new ScheduledThreadPoolExecutor(1,
                Thread.ofPlatform().daemon(true).name("cache-timeout-", 0).factory());
        timer.setRemoveOnCancelPolicy(true);
        timer.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        // A caller's synchronous continuation must not stall the timer or other callers.
        notifications = Executors.newThreadPerTaskExecutor(
                Thread.ofVirtual().name("cache-notify-", 0).factory());
    }

    @Override
    public CompletableFuture<V> get(K key) {
        Objects.requireNonNull(key, "key");
        Attempt rejected = null;
        RejectedExecutionException rejection = null;
        CompletableFuture<V> answer;
        synchronized (lock) {
            if (closed) {
                return CompletableFuture.failedFuture(new IllegalStateException("Cache is closed"));
            }
            Entry entry = entries.computeIfAbsent(key, ignored -> new Entry());
            long age = entry.value == null ? 0 : nanoTime.getAsLong() - entry.publishedAt;
            if (entry.value != null && age < freshNanos) {
                return CompletableFuture.completedFuture(entry.value);
            }
            boolean stale = entry.value != null && age < lifetimeNanos;
            Attempt attempt = entry.attempt;
            if (attempt != null && !attempt.expired && attempt.deadlineReached()) {
                expireLocked(attempt);
                attempt = entry.attempt;
            }
            if (attempt == null) {
                attempt = new Attempt(key, entry);
                entry.attempt = attempt;
                try {
                    workers.execute(attempt);
                    attempt.timeout = timer.schedule(attempt::expire,
                            Math.max(0, timeoutNanos - (System.nanoTime() - attempt.startedAt)),
                            TimeUnit.NANOSECONDS);
                } catch (RejectedExecutionException error) {
                    releaseLocked(attempt);
                    rejected = attempt;
                    rejection = error;
                }
            }
            if (stale) {
                answer = CompletableFuture.completedFuture(entry.value);
            } else if (attempt.expired) {
                answer = CompletableFuture.failedFuture(new TimeoutException("Load timed out"));
            } else {
                var caller = new CompletableFuture<V>();
                attempt.result.whenCompleteAsync((value, error) -> {
                    if (error == null) {
                        caller.complete(value);
                    } else {
                        caller.completeExceptionally(error);
                    }
                }, notifications);
                answer = caller;
            }
            if (rejected != null) {
                rejected.result.completeExceptionally(rejection);
            }
        }
        return answer;
    }

    // All attempt state and entry fields are guarded by lock.
    private void expireLocked(Attempt attempt) {
        attempt.expired = true;
        if (!attempt.running) {
            workers.remove(attempt);
            releaseLocked(attempt);
        }
        attempt.result.completeExceptionally(new TimeoutException("Load timed out"));
    }

    private void releaseLocked(Attempt attempt) {
        attempt.finished = true;
        if (attempt.entry.attempt == attempt) {
            attempt.entry.attempt = null;
        }
        if (attempt.timeout != null) {
            attempt.timeout.cancel(false);
        }
    }

    @Override
    public void close() {
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            for (Entry entry : entries.values()) {
                if (entry.attempt != null) {
                    Attempt attempt = entry.attempt;
                    releaseLocked(attempt);
                    attempt.result.completeExceptionally(new IllegalStateException("Cache is closed"));
                }
            }
            entries.clear();
        }
        workers.shutdownNow();
        timer.shutdownNow();
        // Accepted notifications must run even if their virtual threads have not started yet.
        // shutdown() does not wait for them or for user continuations.
        notifications.shutdown();
    }

    private final class Entry {
        private V value;
        private long publishedAt;
        private Attempt attempt;
    }

    private final class Attempt implements Runnable {
        private final K key;
        private final Entry entry;
        private final long startedAt = System.nanoTime();
        private final CompletableFuture<V> result = new CompletableFuture<>();
        private ScheduledFuture<?> timeout;
        private boolean running;
        private boolean expired;
        private boolean finished;

        private Attempt(K key, Entry entry) {
            this.key = key;
            this.entry = entry;
        }

        private boolean deadlineReached() {
            return System.nanoTime() - startedAt >= timeoutNanos;
        }

        private void expire() {
            synchronized (lock) {
                if (finished || expired) {
                    return;
                }
                expireLocked(this);
            }
        }

        @Override
        public void run() {
            boolean timedOut;
            synchronized (lock) {
                if (finished || closed) {
                    return;
                }
                timedOut = deadlineReached();
                if (timedOut) {
                    expireLocked(this);
                } else {
                    running = true;
                }
            }
            if (timedOut) {
                return;
            }
            try {
                CompletionStage<V> stage = Objects.requireNonNull(loader.load(key, AsyncCacheImpl.this),
                        "Loader returned a null stage");
                stage.whenComplete(this::finish);
            } catch (Throwable error) {
                finish(null, error);
            }
        }

        private void finish(V value, Throwable error) {
            while (error instanceof CompletionException && error.getCause() != null) {
                error = error.getCause();
            }
            synchronized (lock) {
                if (finished || closed) {
                    return;
                }
                if (expired || deadlineReached()) {
                    error = new TimeoutException("Load timed out");
                } else if (error == null) {
                    if (value == null) {
                        error = new NullPointerException("Loader returned a null value");
                    } else {
                        entry.value = value;
                        entry.publishedAt = nanoTime.getAsLong();
                    }
                }
                releaseLocked(this);
                // result is private: its only dependents use the notification executor.
                // Submitting their notifications here also orders completion against close().
                if (error == null) {
                    result.complete(value);
                } else {
                    result.completeExceptionally(error);
                }
            }
        }
    }
}
