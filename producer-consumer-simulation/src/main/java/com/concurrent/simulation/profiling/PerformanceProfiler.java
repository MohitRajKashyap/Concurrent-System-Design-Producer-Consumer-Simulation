package com.concurrent.simulation.profiling;

import com.concurrent.simulation.buffer.TaskBuffer;
import com.concurrent.simulation.statistics.StatisticsCollector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Real-time performance profiler that samples key metrics at a fixed interval
 * during a running simulation and produces a time-series snapshot list.
 *
 * <h2>Metrics Sampled Per Interval</h2>
 * <ul>
 *   <li>Throughput (tasks/s) at sample time</li>
 *   <li>Buffer queue depth</li>
 *   <li>JVM heap usage (MB)</li>
 *   <li>JVM process CPU load (%)</li>
 *   <li>Live thread count</li>
 * </ul>
 *
 * <h2>Usage</h2>
 * <pre>
 *   PerformanceProfiler profiler = new PerformanceProfiler(stats, buffer, 500);
 *   profiler.start();
 *   // ... run simulation ...
 *   profiler.stop();
 *   List&lt;Snapshot&gt; snapshots = profiler.getSnapshots();
 * </pre>
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public class PerformanceProfiler {

    private static final Logger log = LoggerFactory.getLogger(PerformanceProfiler.class);

    private final StatisticsCollector     stats;
    private final TaskBuffer              buffer;
    private final long                    intervalMs;
    private final List<Snapshot>          snapshots     = Collections.synchronizedList(new ArrayList<>());
    private final AtomicBoolean           running       = new AtomicBoolean(false);
    private       ScheduledExecutorService scheduler;

    /**
     * @param stats      live statistics collector
     * @param buffer     shared task buffer to observe queue depth
     * @param intervalMs sampling interval in milliseconds
     */
    public PerformanceProfiler(StatisticsCollector stats, TaskBuffer buffer, long intervalMs) {
        this.stats      = stats;
        this.buffer     = buffer;
        this.intervalMs = intervalMs;
    }

    // ── Lifecycle ─────────────────────────────────────────────────────────────

    /**
     * Starts periodic sampling.
     * Safe to call multiple times; subsequent calls are no-ops if already running.
     */
    public synchronized void start() {
        if (running.compareAndSet(false, true)) {
            scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "perf-profiler");
                t.setDaemon(true);
                return t;
            });
            scheduler.scheduleAtFixedRate(this::sample, 0, intervalMs, TimeUnit.MILLISECONDS);
            log.info("PerformanceProfiler started: interval={}ms", intervalMs);
        }
    }

    /**
     * Stops periodic sampling and shuts down the scheduler.
     * Waits up to 5 seconds for the current sample to complete.
     */
    public synchronized void stop() {
        if (running.compareAndSet(true, false)) {
            scheduler.shutdown();
            try {
                if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                    scheduler.shutdownNow();
                }
            } catch (InterruptedException e) {
                scheduler.shutdownNow();
                Thread.currentThread().interrupt();
            }
            log.info("PerformanceProfiler stopped. {} snapshots collected.", snapshots.size());
        }
    }

    // ── Sampling ──────────────────────────────────────────────────────────────

    private void sample() {
        try {
            Snapshot snap = new Snapshot(
                System.currentTimeMillis(),
                stats.getThroughputPerSecond(),
                buffer.size(),
                SystemMetrics.getHeapUsedMB(),
                SystemMetrics.getProcessCpuLoad() * 100.0,
                SystemMetrics.getLiveThreadCount(),
                stats.getTotalProduced(),
                stats.getTotalConsumed(),
                stats.getAverageLatencyMs()
            );
            snapshots.add(snap);
            log.debug("Profiler sample: {}", snap);
        } catch (Exception e) {
            log.warn("Profiler sample failed: {}", e.getMessage());
        }
    }

    // ── Accessors ─────────────────────────────────────────────────────────────

    /** @return unmodifiable list of all collected snapshots in insertion order */
    public List<Snapshot> getSnapshots() {
        return Collections.unmodifiableList(new ArrayList<>(snapshots));
    }

    /** @return number of snapshots collected so far */
    public int getSnapshotCount() { return snapshots.size(); }

    /** @return peak queue depth observed across all snapshots */
    public int getPeakQueueDepth() {
        return snapshots.stream().mapToInt(Snapshot::queueDepth).max().orElse(0);
    }

    /** @return peak heap usage (MB) observed */
    public double getPeakHeapMB() {
        return snapshots.stream().mapToDouble(Snapshot::heapUsedMB).max().orElse(0.0);
    }

    /** @return peak throughput (tasks/s) observed across all snapshots */
    public double getPeakThroughput() {
        return snapshots.stream().mapToDouble(Snapshot::throughputPerSec).max().orElse(0.0);
    }

    /**
     * Formats all snapshots as a CSV string (header + rows).
     *
     * @return CSV-formatted time series
     */
    public String toCsv() {
        StringBuilder sb = new StringBuilder(
            "timestampMs,throughput/s,queueDepth,heapMB,cpuPct,threads,produced,consumed,avgLatencyMs\n");
        synchronized (snapshots) {
            for (Snapshot s : snapshots) {
                sb.append(s.timestampMs()).append(',')
                  .append(String.format("%.2f", s.throughputPerSec())).append(',')
                  .append(s.queueDepth()).append(',')
                  .append(String.format("%.2f", s.heapUsedMB())).append(',')
                  .append(String.format("%.1f", s.cpuLoadPct())).append(',')
                  .append(s.liveThreads()).append(',')
                  .append(s.totalProduced()).append(',')
                  .append(s.totalConsumed()).append(',')
                  .append(String.format("%.2f", s.avgLatencyMs())).append('\n');
            }
        }
        return sb.toString();
    }

    // ── Snapshot record ───────────────────────────────────────────────────────

    /**
     * Immutable point-in-time metrics snapshot.
     *
     * @param timestampMs     wall-clock time of this sample (epoch ms)
     * @param throughputPerSec tasks completed per second at sample time
     * @param queueDepth      buffer queue size at sample time
     * @param heapUsedMB      JVM heap used (MB) at sample time
     * @param cpuLoadPct      JVM process CPU load percentage (0-100) at sample time
     * @param liveThreads     live JVM thread count at sample time
     * @param totalProduced   cumulative tasks produced at sample time
     * @param totalConsumed   cumulative tasks consumed at sample time
     * @param avgLatencyMs    running average end-to-end latency (ms) at sample time
     */
    public record Snapshot(
            long   timestampMs,
            double throughputPerSec,
            int    queueDepth,
            double heapUsedMB,
            double cpuLoadPct,
            int    liveThreads,
            long   totalProduced,
            long   totalConsumed,
            double avgLatencyMs
    ) {
        @Override
        public String toString() {
            return String.format(
                "Snapshot{t=%d, tput=%.1f/s, q=%d, heap=%.1fMB, cpu=%.1f%%, threads=%d}",
                timestampMs, throughputPerSec, queueDepth, heapUsedMB, cpuLoadPct, liveThreads);
        }
    }
}
