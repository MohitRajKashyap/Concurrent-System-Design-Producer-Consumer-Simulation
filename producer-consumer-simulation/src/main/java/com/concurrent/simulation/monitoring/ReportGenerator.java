package com.concurrent.simulation.monitoring;

import com.concurrent.simulation.statistics.StatisticsCollector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Map;

/**
 * Generates CSV and JSON reports from {@link StatisticsCollector} and
 * {@link ContentionMonitor} data.
 *
 * <p>SOLID – Single Responsibility: report generation only; no metrics collection.
 * Open/Closed: add new formats by extending (not modifying) this class.
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public class ReportGenerator {

    private static final Logger log = LoggerFactory.getLogger(ReportGenerator.class);

    private static final DateTimeFormatter TIMESTAMP_FMT =
            DateTimeFormatter.ofPattern("yyyyMMdd_HHmmss").withZone(ZoneId.systemDefault());

    private final StatisticsCollector stats;
    private final ContentionMonitor   contention;
    private final Path                outputDir;

    public ReportGenerator(StatisticsCollector stats, ContentionMonitor contention, String outputDir) {
        this.stats      = stats;
        this.contention = contention;
        this.outputDir  = Path.of(outputDir);
    }

    // ── CSV ───────────────────────────────────────────────────────────────────

    /**
     * Writes a CSV report containing throughput and latency statistics.
     *
     * @return path to the generated file
     * @throws IOException on write failure
     */
    public Path writeCsvReport() throws IOException {
        ensureOutputDir();
        String filename = "simulation-report-" + TIMESTAMP_FMT.format(Instant.now()) + ".csv";
        Path file = outputDir.resolve("csv").resolve(filename);
        Files.createDirectories(file.getParent());

        try (PrintWriter w = new PrintWriter(Files.newBufferedWriter(file, StandardCharsets.UTF_8))) {
            // Header
            w.println("Metric,Value");
            w.printf("Total Produced,%d%n",           stats.getTotalProduced());
            w.printf("Total Consumed,%d%n",           stats.getTotalConsumed());
            w.printf("Total Errors,%d%n",             stats.getTotalErrors());
            w.printf("Throughput (tasks/s),%.2f%n",  stats.getThroughputPerSecond());
            w.printf("Avg Latency (ms),%.2f%n",      stats.getAverageLatencyMs());
            w.printf("Min Latency (ms),%d%n",        stats.getMinLatencyMs());
            w.printf("Max Latency (ms),%d%n",        stats.getMaxLatencyMs());
            w.printf("Avg Queue Wait (ms),%.2f%n",   stats.getAverageQueueWaitMs());
            w.println();

            // Per-type breakdown
            w.println("Task Type,Produced,Consumed");
            Map<com.concurrent.simulation.task.TaskType, Long> produced = stats.getProducedByType();
            Map<com.concurrent.simulation.task.TaskType, Long> consumed = stats.getConsumedByType();
            produced.forEach((type, count) ->
                w.printf("%s,%d,%d%n", type.getLabel(), count,
                         consumed.getOrDefault(type, 0L)));
            w.println();

            // Lock contention
            w.println("Lock,Acquisitions,Avg Wait (ms),Max Wait (ms),Contention Rate (%)");
            contention.getAllStatistics().values().forEach(ls ->
                w.printf("%s,%d,%.3f,%.3f,%.1f%n",
                    ls.lockName(), ls.acquisitionCount(),
                    ls.avgWaitMs(), ls.maxWaitMs(), ls.contentionRate() * 100));
        }

        log.info("CSV report written: {}", file);
        return file;
    }

    /**
     * Writes a CSV benchmark comparison table (for multiple thread-pool runs).
     *
     * @param benchmarkRows rows from a benchmark run (each row = one configuration)
     * @return path to the generated file
     * @throws IOException on write failure
     */
    public Path writeBenchmarkCsv(java.util.List<String[]> benchmarkRows) throws IOException {
        ensureOutputDir();
        String filename = "benchmark-" + TIMESTAMP_FMT.format(Instant.now()) + ".csv";
        Path file = outputDir.resolve("csv").resolve(filename);
        Files.createDirectories(file.getParent());

        try (PrintWriter w = new PrintWriter(Files.newBufferedWriter(file, StandardCharsets.UTF_8))) {
            w.println("ThreadPoolSize,Producers,Consumers,TasksTotal," +
                      "Throughput(t/s),AvgLatency(ms),MaxLatency(ms)," +
                      "AvgQueueWait(ms),DurationMs,MemoryUsedMB");
            for (String[] row : benchmarkRows) {
                w.println(String.join(",", row));
            }
        }

        log.info("Benchmark CSV written: {}", file);
        return file;
    }

    // ── JSON ──────────────────────────────────────────────────────────────────

    /**
     * Writes a structured JSON report.
     *
     * @return path to the generated file
     * @throws IOException on write failure
     */
    public Path writeJsonReport() throws IOException {
        ensureOutputDir();
        String filename = "simulation-report-" + TIMESTAMP_FMT.format(Instant.now()) + ".json";
        Path file = outputDir.resolve("json").resolve(filename);
        Files.createDirectories(file.getParent());

        try (PrintWriter w = new PrintWriter(Files.newBufferedWriter(file, StandardCharsets.UTF_8))) {
            w.println("{");
            w.printf("  \"generatedAt\": \"%s\",%n", Instant.now());
            w.println("  \"throughput\": {");
            w.printf("    \"totalProduced\": %d,%n",          stats.getTotalProduced());
            w.printf("    \"totalConsumed\": %d,%n",          stats.getTotalConsumed());
            w.printf("    \"totalErrors\": %d,%n",            stats.getTotalErrors());
            w.printf("    \"tasksPerSecond\": %.2f%n",        stats.getThroughputPerSecond());
            w.println("  },");
            w.println("  \"latency\": {");
            w.printf("    \"averageMs\": %.2f,%n",            stats.getAverageLatencyMs());
            w.printf("    \"minMs\": %d,%n",                  stats.getMinLatencyMs());
            w.printf("    \"maxMs\": %d,%n",                  stats.getMaxLatencyMs());
            w.printf("    \"avgQueueWaitMs\": %.2f%n",        stats.getAverageQueueWaitMs());
            w.println("  },");
            w.println("  \"taskTypeBreakdown\": {");
            Map<com.concurrent.simulation.task.TaskType, Long> produced = stats.getProducedByType();
            Map<com.concurrent.simulation.task.TaskType, Long> consumed = stats.getConsumedByType();
            var entries = produced.entrySet().stream().toList();
            for (int i = 0; i < entries.size(); i++) {
                var entry = entries.get(i);
                String comma = (i < entries.size() - 1) ? "," : "";
                w.printf("    \"%s\": {\"produced\": %d, \"consumed\": %d}%s%n",
                    entry.getKey().getLabel(), entry.getValue(),
                    consumed.getOrDefault(entry.getKey(), 0L), comma);
            }
            w.println("  },");
            w.println("  \"lockContention\": [");
            var lockStats = contention.getAllStatistics().values().stream().toList();
            for (int i = 0; i < lockStats.size(); i++) {
                LockStatistics ls = lockStats.get(i);
                String comma = (i < lockStats.size() - 1) ? "," : "";
                w.printf("    {\"lock\": \"%s\", \"acquisitions\": %d, " +
                         "\"avgWaitMs\": %.3f, \"maxWaitMs\": %.3f, \"contentionRate\": %.4f}%s%n",
                    ls.lockName(), ls.acquisitionCount(),
                    ls.avgWaitMs(), ls.maxWaitMs(), ls.contentionRate(), comma);
            }
            w.println("  ]");
            w.println("}");
        }

        log.info("JSON report written: {}", file);
        return file;
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private void ensureOutputDir() throws IOException {
        Files.createDirectories(outputDir);
    }
}
