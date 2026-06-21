package com.concurrent.simulation.monitoring;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Measures and reports lock contention metrics for named locks in the simulation.
 *
 * <h2>Metrics Collected Per Lock</h2>
 * <ul>
 *   <li>Acquisition count (how many times the lock was acquired)</li>
 *   <li>Total wait time (sum of time waiting to acquire, in nanoseconds)</li>
 *   <li>Maximum wait time (worst single acquisition wait)</li>
 *   <li>Contention count (how many times there was non-trivial wait > threshold)</li>
 * </ul>
 *
 * <h2>Usage Pattern</h2>
 * <pre>
 *   long start = monitor.beforeAcquire("myLock");
 *   lock.lock();
 *   monitor.afterAcquire("myLock", start);
 *   try { ... }
 *   finally { lock.unlock(); }
 * </pre>
 *
 * <h2>Thread Safety</h2>
 * <p>{@link ConcurrentHashMap} for per-lock metrics;
 * {@link LongAdder} for high-throughput sum counters;
 * CAS loop for max-wait tracking.
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public class ContentionMonitor {

    private static final Logger log = LoggerFactory.getLogger(ContentionMonitor.class);

    /** Nanoseconds threshold above which an acquisition is counted as contended. */
    private static final long CONTENTION_THRESHOLD_NS = 1_000_000L; // 1ms

    /** Per-lock metrics. Key = lock name. */
    private final ConcurrentHashMap<String, LockMetrics> metricsMap = new ConcurrentHashMap<>();

    // ── Public API ────────────────────────────────────────────────────────────

    /**
     * Records the timestamp just before attempting to acquire a named lock.
     *
     * @param lockName identifier for the lock being measured
     * @return {@link System#nanoTime()} snapshot (pass to {@link #afterAcquire})
     */
    public long beforeAcquire(String lockName) {
        metricsMap.computeIfAbsent(lockName, LockMetrics::new);
        return System.nanoTime();
    }

    /**
     * Records metrics after the lock has been acquired.
     *
     * @param lockName  the same identifier passed to {@link #beforeAcquire}
     * @param startNs   the value returned by {@link #beforeAcquire}
     */
    public void afterAcquire(String lockName, long startNs) {
        long waitNs = System.nanoTime() - startNs;
        LockMetrics m = metricsMap.computeIfAbsent(lockName, LockMetrics::new);
        m.recordAcquisition(waitNs);

        if (waitNs >= CONTENTION_THRESHOLD_NS) {
            log.debug("Lock [{}] contended: waited {:.3f}ms", lockName, waitNs / 1_000_000.0);
        }
    }

    /**
     * Returns a snapshot of metrics for a specific lock.
     *
     * @param lockName the lock name
     * @return a {@link LockStatistics} snapshot, or {@code null} if untracked
     */
    public LockStatistics getStatistics(String lockName) {
        LockMetrics m = metricsMap.get(lockName);
        return m == null ? null : m.snapshot();
    }

    /**
     * Returns snapshots for all tracked locks.
     *
     * @return unmodifiable map of lockName → statistics
     */
    public Map<String, LockStatistics> getAllStatistics() {
        Map<String, LockStatistics> result = new HashMap<>();
        metricsMap.forEach((k, v) -> result.put(k, v.snapshot()));
        return Collections.unmodifiableMap(result);
    }

    /** Resets all metrics. */
    public void reset() {
        metricsMap.clear();
        log.info("ContentionMonitor reset");
    }

    // ── Inner types ───────────────────────────────────────────────────────────

    /**
     * Mutable, thread-safe metrics holder for a single named lock.
     */
    private static final class LockMetrics {
        final String    lockName;
        final LongAdder acquisitionCount    = new LongAdder();
        final LongAdder totalWaitNs         = new LongAdder();
        final LongAdder contentionCount     = new LongAdder();
        final AtomicLong maxWaitNs          = new AtomicLong(0);

        LockMetrics(String lockName) { this.lockName = lockName; }

        void recordAcquisition(long waitNs) {
            acquisitionCount.increment();
            totalWaitNs.add(waitNs);
            if (waitNs >= CONTENTION_THRESHOLD_NS) contentionCount.increment();
            // CAS loop for max
            long cur;
            do { cur = maxWaitNs.get(); } while (waitNs > cur && !maxWaitNs.compareAndSet(cur, waitNs));
        }

        LockStatistics snapshot() {
            long count = acquisitionCount.sum();
            long total = totalWaitNs.sum();
            long max   = maxWaitNs.get();
            double avg = count == 0 ? 0.0 : (double) total / count;
            return new LockStatistics(lockName, count, total, (long) avg, max, contentionCount.sum());
        }
    }
}
