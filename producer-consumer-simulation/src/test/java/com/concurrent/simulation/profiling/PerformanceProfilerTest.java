package com.concurrent.simulation.profiling;

import com.concurrent.simulation.buffer.BoundedBlockingBuffer;
import com.concurrent.simulation.buffer.TaskBuffer;
import com.concurrent.simulation.statistics.StatisticsCollector;
import org.junit.jupiter.api.*;

import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link PerformanceProfiler}.
 */
@DisplayName("PerformanceProfiler Tests")
class PerformanceProfilerTest {

    private StatisticsCollector stats;
    private TaskBuffer          buffer;
    private PerformanceProfiler profiler;

    @BeforeEach void setUp() {
        stats    = new StatisticsCollector();
        buffer   = new BoundedBlockingBuffer(64);
        profiler = new PerformanceProfiler(stats, buffer, 50);
    }
    @AfterEach void tearDown() { profiler.stop(); }

    // ── polling helper ────────────────────────────────────────────────────────

    private void awaitTrue(long timeoutMs, java.util.function.BooleanSupplier cond)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (!cond.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline)
                fail("Condition not met within " + timeoutMs + "ms");
            Thread.sleep(40);
        }
    }

    // ── lifecycle ─────────────────────────────────────────────────────────────

    @Test @DisplayName("Starts with zero snapshots")
    void initialState_zeroSnapshots() { assertEquals(0, profiler.getSnapshotCount()); }

    @Test @DisplayName("Snapshots accumulate after start") @Timeout(5)
    void afterStart_accumulates() throws Exception {
        profiler.start();
        awaitTrue(3_000, () -> profiler.getSnapshotCount() >= 3);
        assertTrue(profiler.getSnapshotCount() >= 3);
    }

    @Test @DisplayName("Stop halts further sampling") @Timeout(5)
    void afterStop_noMoreSnapshots() throws Exception {
        profiler.start();
        awaitTrue(3_000, () -> profiler.getSnapshotCount() >= 2);
        profiler.stop();
        int after = profiler.getSnapshotCount();
        Thread.sleep(200);
        assertEquals(after, profiler.getSnapshotCount());
    }

    @Test @DisplayName("getSnapshots returns unmodifiable list") @Timeout(5)
    void getSnapshots_unmodifiable() throws Exception {
        profiler.start();
        awaitTrue(3_000, () -> profiler.getSnapshotCount() >= 1);
        assertThrows(UnsupportedOperationException.class,
            () -> profiler.getSnapshots().add(null));
    }

    @Test @DisplayName("Double start is a no-op")
    void doubleStart_noOp() {
        profiler.start();
        assertDoesNotThrow(() -> profiler.start());
    }

    @Test @DisplayName("Stop before start is safe")
    void stopBeforeStart_safe() { assertDoesNotThrow(() -> profiler.stop()); }

    // ── snapshot content ──────────────────────────────────────────────────────

    @Test @DisplayName("Snapshot timestamps are positive") @Timeout(5)
    void snapshot_timestamps_positive() throws Exception {
        profiler.start();
        awaitTrue(3_000, () -> profiler.getSnapshotCount() >= 1);
        profiler.getSnapshots().forEach(s -> assertTrue(s.timestampMs() > 0));
    }

    @Test @DisplayName("Snapshot liveThreads >= 1") @Timeout(5)
    void snapshot_liveThreads_positive() throws Exception {
        profiler.start();
        awaitTrue(3_000, () -> profiler.getSnapshotCount() >= 1);
        profiler.getSnapshots().forEach(s -> assertTrue(s.liveThreads() >= 1));
    }

    @Test @DisplayName("Snapshot heapUsedMB > 0") @Timeout(5)
    void snapshot_heapMB_positive() throws Exception {
        profiler.start();
        awaitTrue(3_000, () -> profiler.getSnapshotCount() >= 1);
        profiler.getSnapshots().forEach(s -> assertTrue(s.heapUsedMB() > 0));
    }

    @Test @DisplayName("Snapshot toString non-empty") @Timeout(5)
    void snapshot_toString_nonEmpty() throws Exception {
        profiler.start();
        awaitTrue(3_000, () -> profiler.getSnapshotCount() >= 1);
        PerformanceProfiler.Snapshot s = profiler.getSnapshots().get(0);
        assertFalse(s.toString().isBlank());
    }

    // ── aggregate ─────────────────────────────────────────────────────────────

    @Test @DisplayName("peakQueueDepth non-negative") @Timeout(5)
    void peakQueueDepth_nonNegative() throws Exception {
        profiler.start();
        awaitTrue(3_000, () -> profiler.getSnapshotCount() >= 2);
        assertTrue(profiler.getPeakQueueDepth() >= 0);
    }

    @Test @DisplayName("peakHeapMB positive") @Timeout(5)
    void peakHeapMB_positive() throws Exception {
        profiler.start();
        awaitTrue(3_000, () -> profiler.getSnapshotCount() >= 2);
        assertTrue(profiler.getPeakHeapMB() > 0);
    }

    @Test @DisplayName("peakThroughput non-negative") @Timeout(5)
    void peakThroughput_nonNegative() throws Exception {
        profiler.start();
        awaitTrue(3_000, () -> profiler.getSnapshotCount() >= 2);
        assertTrue(profiler.getPeakThroughput() >= 0.0);
    }

    // ── CSV ───────────────────────────────────────────────────────────────────

    @Test @DisplayName("toCsv has header + at least one row") @Timeout(5)
    void toCsv_headerAndRow() throws Exception {
        profiler.start();
        awaitTrue(3_000, () -> profiler.getSnapshotCount() >= 1);
        String csv = profiler.toCsv();
        assertTrue(csv.startsWith("timestampMs"));
        assertTrue(csv.strip().split("\n").length >= 2);
    }

    @Test @DisplayName("toCsv rows have 9 columns") @Timeout(5)
    void toCsv_nineColumns() throws Exception {
        profiler.start();
        awaitTrue(3_000, () -> profiler.getSnapshotCount() >= 1);
        String[] lines = profiler.toCsv().strip().split("\n");
        if (lines.length >= 2) assertEquals(9, lines[1].split(",").length);
    }
}
