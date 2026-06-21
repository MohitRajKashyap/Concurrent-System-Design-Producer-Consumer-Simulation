package com.concurrent.simulation.profiling;

/**
 * Immutable record capturing performance results for a single benchmark configuration.
 *
 * <p>One {@code BenchmarkResult} is produced per thread-pool size tested by {@link BenchmarkRunner}.
 *
 * @param threadPoolSize   size of the executor thread pool
 * @param producerCount    number of producer threads
 * @param consumerCount    number of consumer threads
 * @param totalTasks       total tasks produced during the benchmark
 * @param tasksCompleted   tasks successfully consumed and completed
 * @param durationMs       wall-clock duration of the benchmark in milliseconds
 * @param throughputPerSec tasks completed per second
 * @param avgLatencyMs     average end-to-end task latency in milliseconds
 * @param maxLatencyMs     worst-case task latency in milliseconds
 * @param avgQueueWaitMs   average time tasks spent waiting in the buffer
 * @param peakQueueSize    maximum observed buffer queue depth
 * @param heapUsedMB       JVM heap used at benchmark end (MB)
 * @param cpuLoadPct       average JVM process CPU load during the run (0-100)
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public record BenchmarkResult(
        int    threadPoolSize,
        int    producerCount,
        int    consumerCount,
        long   totalTasks,
        long   tasksCompleted,
        long   durationMs,
        double throughputPerSec,
        double avgLatencyMs,
        long   maxLatencyMs,
        double avgQueueWaitMs,
        int    peakQueueSize,
        double heapUsedMB,
        double cpuLoadPct
) {

    /**
     * Returns a formatted row suitable for inclusion in a CSV or console table.
     * Columns match the header: ThreadPool, Producers, Consumers, Tasks,
     * Throughput, AvgLatency, MaxLatency, QueueWait, Duration, HeapMB.
     */
    public String[] toCsvRow() {
        return new String[]{
            String.valueOf(threadPoolSize),
            String.valueOf(producerCount),
            String.valueOf(consumerCount),
            String.valueOf(totalTasks),
            String.format("%.2f", throughputPerSec),
            String.format("%.2f", avgLatencyMs),
            String.valueOf(maxLatencyMs),
            String.format("%.2f", avgQueueWaitMs),
            String.valueOf(durationMs),
            String.format("%.1f", heapUsedMB)
        };
    }

    @Override
    public String toString() {
        return String.format(
            "| %-12d | %-9d | %-9d | %-10d | %-14.1f | %-13.2f | %-13d | %-8.1f |",
            threadPoolSize, producerCount, consumerCount, tasksCompleted,
            throughputPerSec, avgLatencyMs, maxLatencyMs, heapUsedMB);
    }

    /** Returns the table header line matching {@link #toString()}. */
    public static String tableHeader() {
        return String.format(
            "| %-12s | %-9s | %-9s | %-10s | %-14s | %-13s | %-13s | %-8s |",
            "ThreadPool", "Producers", "Consumers", "Completed",
            "Throughput/s", "AvgLatency", "MaxLatency", "HeapMB");
    }
}
