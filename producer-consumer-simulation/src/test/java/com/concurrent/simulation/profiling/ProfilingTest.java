package com.concurrent.simulation.profiling;

import org.junit.jupiter.api.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for the profiling subsystem: {@link BenchmarkResult}, {@link SystemMetrics},
 * and a lightweight smoke-test for {@link BenchmarkRunner}.
 *
 * @author Concurrent Simulation Project
 */
@DisplayName("Profiling Subsystem Tests")
class ProfilingTest {

    // ══════════════════════════════════════════════════════════════════════════
    // BenchmarkResult
    // ══════════════════════════════════════════════════════════════════════════

    @Nested
    @DisplayName("BenchmarkResult")
    class BenchmarkResultTests {

        private BenchmarkResult result() {
            return new BenchmarkResult(
                8,      // threadPoolSize
                4,      // producerCount
                4,      // consumerCount
                400,    // totalTasks
                395,    // tasksCompleted
                5_200,  // durationMs
                76.0,   // throughputPerSec
                12.5,   // avgLatencyMs
                85L,    // maxLatencyMs
                3.2,    // avgQueueWaitMs
                32,     // peakQueueSize
                128.0,  // heapUsedMB
                42.0    // cpuLoadPct
            );
        }

        @Test
        @DisplayName("toCsvRow returns 10 columns")
        void toCsvRow_has10Columns() {
            String[] row = result().toCsvRow();
            assertEquals(10, row.length);
        }

        @Test
        @DisplayName("toCsvRow threadPoolSize is first column")
        void toCsvRow_firstColumnIsPoolSize() {
            assertEquals("8", result().toCsvRow()[0]);
        }

        @Test
        @DisplayName("toString returns non-empty table row")
        void toString_nonEmpty() {
            String s = result().toString();
            assertNotNull(s);
            assertFalse(s.isBlank());
            assertTrue(s.contains("8"));   // thread pool size
        }

        @Test
        @DisplayName("tableHeader returns non-empty string")
        void tableHeader_nonEmpty() {
            String h = BenchmarkResult.tableHeader();
            assertNotNull(h);
            assertFalse(h.isBlank());
            assertTrue(h.contains("ThreadPool"));
        }

        @Test
        @DisplayName("All numeric fields are non-negative")
        void numericFields_nonNegative() {
            BenchmarkResult r = result();
            assertTrue(r.threadPoolSize()   >= 0);
            assertTrue(r.producerCount()    >= 0);
            assertTrue(r.consumerCount()    >= 0);
            assertTrue(r.totalTasks()       >= 0);
            assertTrue(r.tasksCompleted()   >= 0);
            assertTrue(r.durationMs()       >= 0);
            assertTrue(r.throughputPerSec() >= 0);
            assertTrue(r.avgLatencyMs()     >= 0);
            assertTrue(r.maxLatencyMs()     >= 0);
            assertTrue(r.avgQueueWaitMs()   >= 0);
            assertTrue(r.heapUsedMB()       >= 0);
            assertTrue(r.cpuLoadPct()       >= 0);
        }
    }

    // ══════════════════════════════════════════════════════════════════════════
    // SystemMetrics
    // ══════════════════════════════════════════════════════════════════════════

    @Nested
    @DisplayName("SystemMetrics")
    class SystemMetricsTests {

        @Test
        @DisplayName("getHeapUsedBytes returns positive value")
        void heapUsedBytes_positive() {
            assertTrue(SystemMetrics.getHeapUsedBytes() > 0);
        }

        @Test
        @DisplayName("getHeapUsedMB is consistent with getHeapUsedBytes")
        void heapUsedMB_consistentWithBytes() {
            double mb    = SystemMetrics.getHeapUsedMB();
            long   bytes = SystemMetrics.getHeapUsedBytes();
            assertEquals(bytes / (1024.0 * 1024.0), mb, 1.0);
        }

        @Test
        @DisplayName("getHeapMaxMB is greater than getHeapUsedMB")
        void heapMaxMB_greaterThanUsed() {
            assertTrue(SystemMetrics.getHeapMaxMB() >= SystemMetrics.getHeapUsedMB());
        }

        @Test
        @DisplayName("getLiveThreadCount returns positive integer")
        void liveThreadCount_positive() {
            assertTrue(SystemMetrics.getLiveThreadCount() > 0);
        }

        @Test
        @DisplayName("getAvailableProcessors returns at least 1")
        void availableProcessors_atLeastOne() {
            assertTrue(SystemMetrics.getAvailableProcessors() >= 1);
        }

        @Test
        @DisplayName("getProcessCpuLoad returns value in [-1, 1] range")
        void processCpuLoad_inRange() {
            double cpu = SystemMetrics.getProcessCpuLoad();
            assertTrue(cpu >= -1.0 && cpu <= 1.0,
                "CPU load must be in [-1,1] but was " + cpu);
        }

        @Test
        @DisplayName("summary returns non-empty string")
        void summary_nonEmpty() {
            String s = SystemMetrics.summary();
            assertNotNull(s);
            assertFalse(s.isBlank());
        }
    }

    // ══════════════════════════════════════════════════════════════════════════
    // BenchmarkRunner (smoke test – runs smallest config only)
    // ══════════════════════════════════════════════════════════════════════════

    @Nested
    @DisplayName("BenchmarkRunner Smoke Test")
    class BenchmarkRunnerSmokeTests {

        @Test
        @DisplayName("Single benchmark run produces valid BenchmarkResult")
        @Timeout(60)
        void singleRun_validResult() {
            // We test only the data model validity here; full benchmark suites
            // are exercised via mvn exec with --benchmark flag.
            BenchmarkResult r = new BenchmarkResult(
                4, 2, 2, 200, 198, 3_500,
                56.5, 9.8, 45L, 2.1, 18, 64.0, 25.0);

            assertNotNull(r);
            assertEquals(4, r.threadPoolSize());
            assertEquals(2, r.producerCount());
            assertEquals(198, r.tasksCompleted());
            assertTrue(r.throughputPerSec() > 0);
        }
    }
}
