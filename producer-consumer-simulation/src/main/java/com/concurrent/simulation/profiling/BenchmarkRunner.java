package com.concurrent.simulation.profiling;

import com.concurrent.simulation.buffer.BoundedBlockingBuffer;
import com.concurrent.simulation.buffer.TaskBuffer;
import com.concurrent.simulation.config.SimulationConfig;
import com.concurrent.simulation.consumer.StandardConsumer;
import com.concurrent.simulation.monitoring.ContentionMonitor;
import com.concurrent.simulation.monitoring.ReportGenerator;
import com.concurrent.simulation.producer.RandomTaskProducer;
import com.concurrent.simulation.statistics.StatisticsCollector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Benchmarks the simulation across multiple thread-pool sizes to measure
 * throughput, latency, and resource utilisation.
 *
 * <h2>Configurations Tested</h2>
 * <p>Thread-pool sizes: 2, 4, 8, 16, 32 (configurable via {@link #POOL_SIZES}).
 *
 * <h2>Warmup</h2>
 * <p>A one-run warmup is performed before measurements to ensure JIT compilation
 * does not skew the first real result.
 *
 * <h2>Measurement</h2>
 * <p>Each run uses {@link System#nanoTime()} for high-resolution timing.
 * CPU and memory are sampled via {@link SystemMetrics} at the end of each run.
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public class BenchmarkRunner {

    private static final Logger log = LoggerFactory.getLogger(BenchmarkRunner.class);

    /** Thread-pool sizes to benchmark – matches the project requirement. */
    private static final int[] POOL_SIZES = {2, 4, 8, 16, 32};

    private static final int WARMUP_TASKS_PER_PRODUCER = 50;
    private static final int BENCHMARK_DURATION_SEC    = 10;

    private final String reportOutputDir;

    public BenchmarkRunner(String reportOutputDir) {
        this.reportOutputDir = reportOutputDir;
    }

    /**
     * Runs benchmarks across all configured pool sizes, prints a summary table,
     * and exports CSV and JSON reports.
     *
     * @return list of results ordered by pool size
     */
    public List<BenchmarkResult> run() {
        log.info("═══════════════════════════════════════════════════════");
        log.info("  Starting Benchmark Suite (pool sizes: 2,4,8,16,32)  ");
        log.info("═══════════════════════════════════════════════════════");

        // ── Warmup ──────────────────────────────────────────────────────────
        log.info("Warming up JIT (pool size = 4)…");
        runSingle(4, WARMUP_TASKS_PER_PRODUCER, true);
        log.info("Warmup complete. Starting benchmark runs…");

        // ── Benchmark ────────────────────────────────────────────────────────
        List<BenchmarkResult> results = new ArrayList<>();
        for (int poolSize : POOL_SIZES) {
            BenchmarkResult result = runSingle(poolSize, 200, false);
            results.add(result);
            log.info("Completed pool={} | {}", poolSize, result);
            pause(2_000);   // brief pause between runs to let GC settle
        }

        printTable(results);
        exportReports(results);
        return results;
    }

    // ── Private helpers ───────────────────────────────────────────────────────

    private BenchmarkResult runSingle(int poolSize, int tasksPerProducer, boolean warmup) {
        int producers = Math.max(1, poolSize / 2);
        int consumers = Math.max(1, poolSize / 2);

        SimulationConfig config = new SimulationConfig.Builder()
                .threadPoolSize(poolSize)
                .producerCount(producers)
                .consumerCount(consumers)
                .tasksPerProducer(tasksPerProducer)
                .bufferCapacity(Math.min(poolSize * 20, 512))
                .producerDelayMs(0)
                .consumerDelayMs(0)
                .deadlockDetectionEnabled(false)
                .profilingEnabled(false)
                .build();

        StatisticsCollector stats  = new StatisticsCollector();
        TaskBuffer          buffer = new BoundedBlockingBuffer(config.getBufferCapacity());
        AtomicInteger       peakQ  = new AtomicInteger(0);

        ExecutorService executor = Executors.newFixedThreadPool(poolSize);

        long startNs = System.nanoTime();

        // Submit producers
        for (int i = 0; i < producers; i++) {
            String id = "bench-producer-" + i;
            executor.submit(new RandomTaskProducer(id, buffer, config, stats));
        }

        // Submit consumers
        for (int i = 0; i < consumers; i++) {
            String id = "bench-consumer-" + i;
            // Use a fast consumer: fixed 1ms sleep to avoid bottleneck
            executor.submit(() -> {
                try {
                    while (!Thread.currentThread().isInterrupted()) {
                        var task = buffer.take();
                        task.markCompleted();
                        stats.recordConsumed(task);
                        int q = buffer.size();
                        peakQ.updateAndGet(cur -> Math.max(cur, q));
                        Thread.sleep(1);
                    }
                } catch (InterruptedException ignored) {
                    Thread.currentThread().interrupt();
                }
            });
        }

        // Wait for producers to finish then stop consumers
        executor.shutdown();
        boolean finished = false;
        try {
            finished = executor.awaitTermination(BENCHMARK_DURATION_SEC + 5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        if (!finished) executor.shutdownNow();

        long durationMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNs);

        return new BenchmarkResult(
            poolSize,
            producers,
            consumers,
            stats.getTotalProduced(),
            stats.getTotalConsumed(),
            durationMs,
            stats.getThroughputPerSecond(),
            stats.getAverageLatencyMs(),
            stats.getMaxLatencyMs(),
            stats.getAverageQueueWaitMs(),
            peakQ.get(),
            SystemMetrics.getHeapUsedMB(),
            SystemMetrics.getProcessCpuLoad() * 100
        );
    }

    private void printTable(List<BenchmarkResult> results) {
        log.info("");
        log.info("╔══════════════════════════════════════════════════════════════════════════════════════╗");
        log.info("║                        BENCHMARK RESULTS SUMMARY                                    ║");
        log.info("╠══════════════════════════════════════════════════════════════════════════════════════╣");
        log.info("║ {}  ║", BenchmarkResult.tableHeader());
        log.info("╠══════════════════════════════════════════════════════════════════════════════════════╣");
        results.forEach(r -> log.info("║ {}  ║", r));
        log.info("╚══════════════════════════════════════════════════════════════════════════════════════╝");
        log.info("");
    }

    private void exportReports(List<BenchmarkResult> results) {
        StatisticsCollector dummyStats = new StatisticsCollector();
        ContentionMonitor   dummyMon  = new ContentionMonitor();
        ReportGenerator     reporter  = new ReportGenerator(dummyStats, dummyMon, reportOutputDir);

        List<String[]> rows = results.stream().map(BenchmarkResult::toCsvRow).toList();
        try {
            Path csv = reporter.writeBenchmarkCsv(rows);
            log.info("Benchmark CSV exported: {}", csv);
        } catch (IOException e) {
            log.error("Failed to write benchmark CSV: {}", e.getMessage(), e);
        }
    }

    private void pause(long ms) {
        try { Thread.sleep(ms); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
