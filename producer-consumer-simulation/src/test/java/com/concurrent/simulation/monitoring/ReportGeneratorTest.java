package com.concurrent.simulation.monitoring;

import com.concurrent.simulation.statistics.StatisticsCollector;
import com.concurrent.simulation.task.TaskFactory;
import com.concurrent.simulation.task.TaskType;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link ReportGenerator} – CSV and JSON report output.
 *
 * @author Concurrent Simulation Project
 */
@DisplayName("ReportGenerator Tests")
class ReportGeneratorTest {

    @TempDir
    Path tempDir;

    private StatisticsCollector stats;
    private ContentionMonitor   contention;
    private ReportGenerator     reporter;

    @BeforeEach
    void setUp() throws InterruptedException {
        stats      = new StatisticsCollector();
        contention = new ContentionMonitor();

        // Seed some data
        for (int i = 0; i < 5; i++) {
            var task = TaskFactory.create(TaskType.COMPUTE, 5, 1, "P0");
            stats.recordProduced(task);
            task.markEnqueued();
            Thread.sleep(1);
            task.markDequeued();
            Thread.sleep(1);
            task.markCompleted();
            stats.recordConsumed(task);
        }
        long s = contention.beforeAcquire("test-lock");
        contention.afterAcquire("test-lock", s);

        reporter = new ReportGenerator(stats, contention, tempDir.toString());
    }

    // ── CSV report ─────────────────────────────────────────────────────────────

    @Test
    @DisplayName("writeCsvReport creates a file")
    void writeCsvReport_createsFile() throws IOException {
        Path file = reporter.writeCsvReport();
        assertTrue(Files.exists(file), "CSV file should exist");
        assertTrue(file.toString().endsWith(".csv"));
    }

    @Test
    @DisplayName("writeCsvReport file is non-empty")
    void writeCsvReport_nonEmpty() throws IOException {
        Path file = reporter.writeCsvReport();
        assertTrue(Files.size(file) > 0, "CSV file must not be empty");
    }

    @Test
    @DisplayName("writeCsvReport contains expected metrics")
    void writeCsvReport_containsMetrics() throws IOException {
        Path   file    = reporter.writeCsvReport();
        String content = Files.readString(file);
        assertTrue(content.contains("Total Produced"),  "CSV must contain 'Total Produced'");
        assertTrue(content.contains("Total Consumed"),  "CSV must contain 'Total Consumed'");
        assertTrue(content.contains("Throughput"),      "CSV must contain 'Throughput'");
        assertTrue(content.contains("Avg Latency"),     "CSV must contain 'Avg Latency'");
    }

    @Test
    @DisplayName("writeCsvReport contains lock contention section")
    void writeCsvReport_containsLockSection() throws IOException {
        Path   file    = reporter.writeCsvReport();
        String content = Files.readString(file);
        assertTrue(content.contains("test-lock"), "CSV must contain lock name");
    }

    // ── Benchmark CSV ──────────────────────────────────────────────────────────

    @Test
    @DisplayName("writeBenchmarkCsv creates file with header and rows")
    void writeBenchmarkCsv_headerAndRows() throws IOException {
        List<String[]> rows = List.of(
            new String[]{"4", "2", "2", "200", "55.5", "12.0", "80", "3.0", "4000", "64.0"},
            new String[]{"8", "4", "4", "400", "95.0", "10.5", "70", "2.5", "4200", "66.0"}
        );
        Path   file    = reporter.writeBenchmarkCsv(rows);
        String content = Files.readString(file);
        assertTrue(content.contains("ThreadPoolSize"), "Benchmark CSV must have header");
        assertTrue(content.contains("4"),  "Must contain first row data");
        assertTrue(content.contains("8"),  "Must contain second row data");
        String[] lines = content.strip().split("\n");
        assertEquals(3, lines.length, "Header + 2 data rows = 3 lines");
    }

    // ── JSON report ────────────────────────────────────────────────────────────

    @Test
    @DisplayName("writeJsonReport creates a file")
    void writeJsonReport_createsFile() throws IOException {
        Path file = reporter.writeJsonReport();
        assertTrue(Files.exists(file));
        assertTrue(file.toString().endsWith(".json"));
    }

    @Test
    @DisplayName("writeJsonReport is valid JSON structure")
    void writeJsonReport_validJson() throws IOException {
        Path   file    = reporter.writeJsonReport();
        String content = Files.readString(file);
        assertTrue(content.startsWith("{"), "JSON must start with '{'");
        assertTrue(content.endsWith("}\n") || content.endsWith("}"),
            "JSON must end with '}'");
    }

    @Test
    @DisplayName("writeJsonReport contains all top-level sections")
    void writeJsonReport_containsSections() throws IOException {
        Path   file    = reporter.writeJsonReport();
        String content = Files.readString(file);
        assertTrue(content.contains("\"generatedAt\""),       "Must contain generatedAt");
        assertTrue(content.contains("\"throughput\""),        "Must contain throughput section");
        assertTrue(content.contains("\"latency\""),           "Must contain latency section");
        assertTrue(content.contains("\"taskTypeBreakdown\""), "Must contain taskTypeBreakdown");
        assertTrue(content.contains("\"lockContention\""),    "Must contain lockContention");
    }

    @Test
    @DisplayName("writeJsonReport contains lock contention data")
    void writeJsonReport_containsLockData() throws IOException {
        Path   file    = reporter.writeJsonReport();
        String content = Files.readString(file);
        assertTrue(content.contains("test-lock"), "JSON must include lock name");
        assertTrue(content.contains("\"acquisitions\""), "JSON must include acquisitions field");
    }

    @Test
    @DisplayName("Multiple report writes use different filenames")
    void multipleWrites_differentFilenames() throws IOException, InterruptedException {
        Path file1 = reporter.writeCsvReport();
        Thread.sleep(1100); // ensure timestamp differs (1-second resolution in filename)
        Path file2 = reporter.writeCsvReport();
        assertNotEquals(file1.getFileName().toString(), file2.getFileName().toString(),
            "Consecutive report files should have unique names");
    }
}
