package com.concurrent.simulation.monitoring;

import com.concurrent.simulation.statistics.StatisticsCollector;
import com.concurrent.simulation.task.Task;
import com.concurrent.simulation.task.TaskFactory;
import com.concurrent.simulation.task.TaskType;
import org.junit.jupiter.api.*;

import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link StatisticsCollector}.
 *
 * @author Concurrent Simulation Project
 */
@DisplayName("StatisticsCollector Tests")
class StatisticsCollectorTest {

    private StatisticsCollector stats;

    @BeforeEach
    void setUp() { stats = new StatisticsCollector(); }

    // ── Initial state ─────────────────────────────────────────────────────────

    @Test
    @DisplayName("All counters start at zero")
    void initialState_allZero() {
        assertEquals(0, stats.getTotalProduced());
        assertEquals(0, stats.getTotalConsumed());
        assertEquals(0, stats.getTotalErrors());
        assertEquals(0.0, stats.getAverageLatencyMs(), 0.001);
        assertEquals(0.0, stats.getAverageQueueWaitMs(), 0.001);
    }

    // ── recordProduced ────────────────────────────────────────────────────────

    @Test
    @DisplayName("recordProduced increments totalProduced")
    void recordProduced_incrementsCounter() {
        stats.recordProduced(makeTask("P0"));
        stats.recordProduced(makeTask("P0"));
        assertEquals(2, stats.getTotalProduced());
    }

    @Test
    @DisplayName("recordProduced populates per-type breakdown")
    void recordProduced_perTypeBreakdown() {
        Task compute = TaskFactory.create(TaskType.COMPUTE, 5, 1, "P0");
        Task io      = TaskFactory.create(TaskType.IO,      5, 1, "P0");
        stats.recordProduced(compute);
        stats.recordProduced(io);
        assertEquals(1L, stats.getProducedByType().get(TaskType.COMPUTE));
        assertEquals(1L, stats.getProducedByType().get(TaskType.IO));
    }

    @Test
    @DisplayName("recordProduced populates per-producer breakdown")
    void recordProduced_perProducerBreakdown() {
        stats.recordProduced(makeTask("producer-A"));
        stats.recordProduced(makeTask("producer-A"));
        stats.recordProduced(makeTask("producer-B"));
        assertEquals(2L, stats.getProducedByProducer().get("producer-A"));
        assertEquals(1L, stats.getProducedByProducer().get("producer-B"));
    }

    // ── recordConsumed ────────────────────────────────────────────────────────

    @Test
    @DisplayName("recordConsumed increments totalConsumed")
    void recordConsumed_incrementsCounter() throws InterruptedException {
        Task task = makeConsumedTask();
        stats.recordConsumed(task);
        assertEquals(1, stats.getTotalConsumed());
    }

    @Test
    @DisplayName("Latency metrics updated on recordConsumed")
    void recordConsumed_updatesLatency() throws InterruptedException {
        Task task = makeConsumedTask();
        stats.recordConsumed(task);
        assertTrue(stats.getAverageLatencyMs() >= 0);
        assertTrue(stats.getMinLatencyMs() >= 0);
        assertTrue(stats.getMaxLatencyMs() >= stats.getMinLatencyMs());
    }

    @Test
    @DisplayName("recordConsumed tracks per-type consumed")
    void recordConsumed_perType() throws InterruptedException {
        Task t = TaskFactory.create(TaskType.CACHE, 5, 1, "P0");
        t.markEnqueued();
        t.markDequeued();
        t.markCompleted();
        stats.recordConsumed(t);
        assertEquals(1L, stats.getConsumedByType().get(TaskType.CACHE));
    }

    // ── recordError ───────────────────────────────────────────────────────────

    @Test
    @DisplayName("recordError increments error counter")
    void recordError_incrementsCounter() {
        stats.recordError(makeTask("P0"), new RuntimeException("test error"));
        assertEquals(1, stats.getTotalErrors());
    }

    // ── throughput ────────────────────────────────────────────────────────────

    @Test
    @DisplayName("getThroughputPerSecond is non-negative")
    void throughput_nonNegative() throws InterruptedException {
        stats.recordConsumed(makeConsumedTask());
        assertTrue(stats.getThroughputPerSecond() >= 0.0);
    }

    // ── summary ───────────────────────────────────────────────────────────────

    @Test
    @DisplayName("summary string is non-null and non-empty")
    void summary_nonEmpty() {
        assertNotNull(stats.summary());
        assertFalse(stats.summary().isBlank());
    }

    // ── Thread safety ─────────────────────────────────────────────────────────

    @Test
    @DisplayName("Concurrent recordProduced from many threads is accurate")
    @Timeout(10)
    void concurrentProduced_accurate() throws InterruptedException {
        int threads = 10;
        int each    = 100;
        ExecutorService exec = Executors.newFixedThreadPool(threads);
        CountDownLatch done  = new CountDownLatch(threads);

        for (int i = 0; i < threads; i++) {
            exec.submit(() -> {
                for (int j = 0; j < each; j++) stats.recordProduced(makeTask("PT"));
                done.countDown();
            });
        }
        done.await(8, TimeUnit.SECONDS);
        exec.shutdownNow();
        assertEquals((long) threads * each, stats.getTotalProduced());
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private Task makeTask(String producerId) {
        return TaskFactory.create(TaskType.COMPUTE, 5, 1, producerId);
    }

    private Task makeConsumedTask() throws InterruptedException {
        Task task = makeTask("P0");
        task.markEnqueued();
        Thread.sleep(1);
        task.markDequeued();
        Thread.sleep(1);
        task.markCompleted();
        return task;
    }
}
