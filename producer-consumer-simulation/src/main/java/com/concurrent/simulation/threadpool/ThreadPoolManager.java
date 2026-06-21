package com.concurrent.simulation.threadpool;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Centralized manager for creating, monitoring, and gracefully shutting down
 * {@link ExecutorService} thread pools used by the simulation.
 *
 * <h2>Pool Types Supported</h2>
 * <ul>
 *   <li>{@link #newFixedPool(String, int)}       — fixed number of threads</li>
 *   <li>{@link #newCachedPool(String)}            — unbounded elastic pool</li>
 *   <li>{@link #newScheduledPool(String, int)}    — {@link ScheduledExecutorService}</li>
 *   <li>{@link #newWorkStealingPool(String)}      — Java 8 ForkJoin-based work-stealing</li>
 * </ul>
 *
 * <h2>Thread Factory</h2>
 * <p>All pools use a named {@link SimulationThreadFactory} to give threads
 * descriptive names (e.g. {@code producer-pool-0}), which makes thread dumps
 * and profiler outputs far more readable.
 *
 * <h2>Graceful Shutdown Protocol</h2>
 * <pre>
 *   1. shutdown()           — stop accepting new tasks
 *   2. awaitTermination()   — wait up to {@code timeoutSec} for in-flight tasks
 *   3. shutdownNow()        — interrupt remaining threads if timeout exceeded
 * </pre>
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public class ThreadPoolManager {

    private static final Logger log = LoggerFactory.getLogger(ThreadPoolManager.class);

    private static final long DEFAULT_SHUTDOWN_TIMEOUT_SEC = 30;

    // ── Factory methods ───────────────────────────────────────────────────────

    /**
     * Creates a fixed-size thread pool.
     *
     * @param name      pool name (used as thread-name prefix)
     * @param nThreads  exact number of threads
     * @return configured {@link ExecutorService}
     */
    public static ExecutorService newFixedPool(String name, int nThreads) {
        log.info("Creating fixed pool '{}': threads={}", name, nThreads);
        return new ThreadPoolExecutor(
            nThreads, nThreads,
            0L, TimeUnit.MILLISECONDS,
            new LinkedBlockingQueue<>(),
            new SimulationThreadFactory(name),
            new ThreadPoolExecutor.CallerRunsPolicy()   // back-pressure: caller runs if queue full
        );
    }

    /**
     * Creates a cached (elastic) thread pool suitable for burst workloads.
     * Threads idle for 60 seconds are terminated.
     *
     * @param name pool name prefix
     * @return configured {@link ExecutorService}
     */
    public static ExecutorService newCachedPool(String name) {
        log.info("Creating cached pool '{}'", name);
        return new ThreadPoolExecutor(
            0, Integer.MAX_VALUE,
            60L, TimeUnit.SECONDS,
            new SynchronousQueue<>(),
            new SimulationThreadFactory(name),
            new ThreadPoolExecutor.AbortPolicy()
        );
    }

    /**
     * Creates a scheduled thread pool.
     *
     * @param name     pool name prefix
     * @param nThreads core thread count
     * @return {@link ScheduledExecutorService}
     */
    public static ScheduledExecutorService newScheduledPool(String name, int nThreads) {
        log.info("Creating scheduled pool '{}': coreThreads={}", name, nThreads);
        return Executors.newScheduledThreadPool(nThreads, new SimulationThreadFactory(name));
    }

    /**
     * Creates a work-stealing pool backed by a {@link ForkJoinPool}.
     * Best for compute-intensive tasks with unpredictable duration.
     *
     * @param name pool name prefix (for logging)
     * @return work-stealing {@link ExecutorService}
     */
    public static ExecutorService newWorkStealingPool(String name) {
        int parallelism = Runtime.getRuntime().availableProcessors();
        log.info("Creating work-stealing pool '{}': parallelism={}", name, parallelism);
        return Executors.newWorkStealingPool(parallelism);
    }

    // ── Shutdown helpers ──────────────────────────────────────────────────────

    /**
     * Gracefully shuts down an executor, waiting up to {@code timeoutSec} seconds.
     *
     * @param executor   the pool to shut down
     * @param name       display name for logging
     * @param timeoutSec maximum wait in seconds
     */
    public static void shutdown(ExecutorService executor, String name, long timeoutSec) {
        if (executor == null || executor.isShutdown()) return;
        log.info("Shutting down pool '{}'…", name);
        executor.shutdown();
        try {
            if (!executor.awaitTermination(timeoutSec, TimeUnit.SECONDS)) {
                log.warn("Pool '{}' did not terminate in {}s; forcing shutdown", name, timeoutSec);
                executor.shutdownNow();
                if (!executor.awaitTermination(10, TimeUnit.SECONDS)) {
                    log.error("Pool '{}' did not terminate after forced shutdown", name);
                }
            } else {
                log.info("Pool '{}' terminated cleanly", name);
            }
        } catch (InterruptedException e) {
            executor.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    /** Shuts down with the default 30-second timeout. */
    public static void shutdown(ExecutorService executor, String name) {
        shutdown(executor, name, DEFAULT_SHUTDOWN_TIMEOUT_SEC);
    }

    /**
     * Returns a snapshot of thread-pool metrics for a {@link ThreadPoolExecutor}.
     *
     * @param executor the executor to inspect (must be a {@link ThreadPoolExecutor})
     * @return formatted metrics string, or a message if the cast fails
     */
    public static String metrics(ExecutorService executor) {
        if (executor instanceof ThreadPoolExecutor tpe) {
            return String.format(
                "ThreadPool{active=%d, poolSize=%d, coreSize=%d, maxSize=%d, queueSize=%d, " +
                "completed=%d, isShutdown=%b}",
                tpe.getActiveCount(), tpe.getPoolSize(), tpe.getCorePoolSize(),
                tpe.getMaximumPoolSize(), tpe.getQueue().size(),
                tpe.getCompletedTaskCount(), tpe.isShutdown());
        }
        return "ThreadPool{type=" + executor.getClass().getSimpleName() + "}";
    }

    // ── Named thread factory ──────────────────────────────────────────────────

    /**
     * Custom {@link ThreadFactory} that names threads with a sequential suffix,
     * marks them as non-daemon, and sets normal priority.
     *
     * <p>Named threads appear in thread dumps and profiler views, making
     * debugging significantly easier than the default {@code pool-N-thread-M} naming.
     */
    public static final class SimulationThreadFactory implements ThreadFactory {

        private final String        namePrefix;
        private final ThreadGroup   group;
        private final AtomicInteger counter = new AtomicInteger(0);

        public SimulationThreadFactory(String namePrefix) {
            this.namePrefix = namePrefix;
            this.group      = Thread.currentThread().getThreadGroup();
        }

        @Override
        public Thread newThread(Runnable r) {
            Thread t = new Thread(group, r, namePrefix + "-" + counter.getAndIncrement());
            t.setDaemon(false);
            t.setPriority(Thread.NORM_PRIORITY);
            t.setUncaughtExceptionHandler((thread, ex) ->
                LoggerFactory.getLogger(SimulationThreadFactory.class)
                    .error("Uncaught exception in thread [{}]: {}", thread.getName(), ex.getMessage(), ex));
            return t;
        }

        public String getNamePrefix() { return namePrefix; }
    }

    // ── Pool utilisation tracker ──────────────────────────────────────────────

    /**
     * Lightweight utilisation tracker for a {@link ThreadPoolExecutor}.
     * Samples active / pool-size ratio on demand.
     */
    public static final class PoolUtilisationTracker {

        private final ThreadPoolExecutor tpe;
        private final AtomicLong         sampleCount    = new AtomicLong(0);
        private final AtomicLong         utilisationSum = new AtomicLong(0);

        public PoolUtilisationTracker(ThreadPoolExecutor tpe) { this.tpe = tpe; }

        /** Records one utilisation sample. Call periodically (e.g. every 100ms). */
        public void sample() {
            int pool   = tpe.getPoolSize();
            int active = tpe.getActiveCount();
            if (pool > 0) {
                utilisationSum.addAndGet((long) ((double) active / pool * 100));
                sampleCount.incrementAndGet();
            }
        }

        /** @return average utilisation percentage [0, 100], or 0 if no samples */
        public double getAverageUtilisationPct() {
            long count = sampleCount.get();
            return count == 0 ? 0.0 : (double) utilisationSum.get() / count;
        }

        public long getSampleCount() { return sampleCount.get(); }
    }
}
