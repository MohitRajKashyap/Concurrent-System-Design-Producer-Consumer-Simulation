package com.concurrent.simulation.statistics;

import com.concurrent.simulation.task.Task;
import com.concurrent.simulation.task.TaskType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Thread-safe, high-throughput statistics aggregator for the simulation.
 *
 * <h2>Concurrency Design</h2>
 * <ul>
 *   <li>{@link LongAdder} – preferred over {@link AtomicLong} for counters updated
 *       by many threads (striped cells reduce contention; read via {@code sum()}).</li>
 *   <li>{@link ConcurrentHashMap} – per-producer and per-type breakdown without locks.</li>
 *   <li>Latency min/max use {@code AtomicLong} + CAS loop for lock-free updates.</li>
 * </ul>
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public class StatisticsCollector {

    private static final Logger log = LoggerFactory.getLogger(StatisticsCollector.class);

    // ── Throughput counters ───────────────────────────────────────────────────
    private final LongAdder totalProduced = new LongAdder();
    private final LongAdder totalConsumed = new LongAdder();
    private final LongAdder totalErrors   = new LongAdder();

    // ── Latency accumulators (nanosecond precision) ───────────────────────────
    private final LongAdder   latencySum   = new LongAdder();
    private final LongAdder   latencyCount = new LongAdder();
    private final AtomicLong  latencyMin   = new AtomicLong(Long.MAX_VALUE);
    private final AtomicLong  latencyMax   = new AtomicLong(Long.MIN_VALUE);

    // ── Queue-wait accumulators ───────────────────────────────────────────────
    private final LongAdder queueWaitSum   = new LongAdder();
    private final LongAdder queueWaitCount = new LongAdder();

    // ── Per-type breakdown ────────────────────────────────────────────────────
    private final Map<TaskType, LongAdder> producedByType =
            Collections.synchronizedMap(new EnumMap<>(TaskType.class));
    private final Map<TaskType, LongAdder> consumedByType =
            Collections.synchronizedMap(new EnumMap<>(TaskType.class));

    // ── Per-producer breakdown ────────────────────────────────────────────────
    private final ConcurrentHashMap<String, LongAdder> producedByProducer = new ConcurrentHashMap<>();

    // ── Timing ───────────────────────────────────────────────────────────────
    private final long startTimeNs = System.nanoTime();

    public StatisticsCollector() {
        for (TaskType t : TaskType.values()) {
            producedByType.put(t, new LongAdder());
            consumedByType.put(t, new LongAdder());
        }
        log.info("StatisticsCollector initialised");
    }

    // ── Recording methods ─────────────────────────────────────────────────────

    /**
     * Records a successfully produced task.
     * @param task the produced task (must not be null)
     */
    public void recordProduced(Task task) {
        totalProduced.increment();
        producedByType.get(task.getType()).increment();
        producedByProducer.computeIfAbsent(task.getProducerId(), k -> new LongAdder()).increment();
    }

    /**
     * Records a successfully consumed (processed) task.
     * Updates throughput, latency, and queue-wait metrics.
     *
     * @param task the consumed task; must have been enqueued and dequeued
     */
    public void recordConsumed(Task task) {
        totalConsumed.increment();
        consumedByType.get(task.getType()).increment();

        // End-to-end latency
        long latencyMs = task.totalLatencyMs();
        if (latencyMs >= 0) {
            latencySum.add(latencyMs);
            latencyCount.increment();
            updateMin(latencyMin, latencyMs);
            updateMax(latencyMax, latencyMs);
        }

        // Queue wait time
        long waitMs = task.queueWaitMs();
        if (waitMs >= 0) {
            queueWaitSum.add(waitMs);
            queueWaitCount.increment();
        }
    }

    /**
     * Records a task processing error.
     * @param task the task that failed
     * @param e    the exception thrown during processing
     */
    public void recordError(Task task, Exception e) {
        totalErrors.increment();
        log.warn("Error recorded for task {}: {}", task.getTaskId(), e.getMessage());
    }

    // ── Query methods ─────────────────────────────────────────────────────────

    public long getTotalProduced()  { return totalProduced.sum(); }
    public long getTotalConsumed()  { return totalConsumed.sum(); }
    public long getTotalErrors()    { return totalErrors.sum(); }

    /** Average end-to-end latency in milliseconds, or 0 if no tasks completed. */
    public double getAverageLatencyMs() {
        long count = latencyCount.sum();
        return count == 0 ? 0.0 : (double) latencySum.sum() / count;
    }

    public long getMinLatencyMs() {
        long v = latencyMin.get();
        return v == Long.MAX_VALUE ? 0 : v;
    }

    public long getMaxLatencyMs() {
        long v = latencyMax.get();
        return v == Long.MIN_VALUE ? 0 : v;
    }

    /** Average queue-wait time in milliseconds. */
    public double getAverageQueueWaitMs() {
        long count = queueWaitCount.sum();
        return count == 0 ? 0.0 : (double) queueWaitSum.sum() / count;
    }

    /**
     * Throughput in tasks/second since the collector was created.
     */
    public double getThroughputPerSecond() {
        double elapsedSec = (System.nanoTime() - startTimeNs) / 1_000_000_000.0;
        return elapsedSec <= 0 ? 0.0 : totalConsumed.sum() / elapsedSec;
    }

    public Map<TaskType, Long> getProducedByType() {
        Map<TaskType, Long> result = new EnumMap<>(TaskType.class);
        producedByType.forEach((k, v) -> result.put(k, v.sum()));
        return result;
    }

    public Map<TaskType, Long> getConsumedByType() {
        Map<TaskType, Long> result = new EnumMap<>(TaskType.class);
        consumedByType.forEach((k, v) -> result.put(k, v.sum()));
        return result;
    }

    public Map<String, Long> getProducedByProducer() {
        Map<String, Long> result = new ConcurrentHashMap<>();
        producedByProducer.forEach((k, v) -> result.put(k, v.sum()));
        return result;
    }

    /** Returns a human-readable summary. */
    public String summary() {
        return String.format(
            "Statistics{produced=%d, consumed=%d, errors=%d, " +
            "throughput=%.1f/s, avgLatency=%.2fms, minLatency=%dms, maxLatency=%dms, avgQueueWait=%.2fms}",
            getTotalProduced(), getTotalConsumed(), getTotalErrors(),
            getThroughputPerSecond(), getAverageLatencyMs(),
            getMinLatencyMs(), getMaxLatencyMs(), getAverageQueueWaitMs());
    }

    // ── Private helpers ───────────────────────────────────────────────────────

    /** CAS-based minimum update – lock-free. */
    private void updateMin(AtomicLong ref, long newVal) {
        long current;
        do { current = ref.get(); } while (newVal < current && !ref.compareAndSet(current, newVal));
    }

    /** CAS-based maximum update – lock-free. */
    private void updateMax(AtomicLong ref, long newVal) {
        long current;
        do { current = ref.get(); } while (newVal > current && !ref.compareAndSet(current, newVal));
    }
}
