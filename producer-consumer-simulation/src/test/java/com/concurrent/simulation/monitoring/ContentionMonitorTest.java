package com.concurrent.simulation.monitoring;

import org.junit.jupiter.api.*;

import java.util.Map;
import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link ContentionMonitor} and {@link LockStatistics}.
 *
 * @author Concurrent Simulation Project
 */
@DisplayName("ContentionMonitor Tests")
class ContentionMonitorTest {

    private ContentionMonitor monitor;

    @BeforeEach
    void setUp() { monitor = new ContentionMonitor(); }

    // ── Basic recording ───────────────────────────────────────────────────────

    @Test
    @DisplayName("getStatistics returns null for untracked lock")
    void untracked_returnsNull() {
        assertNull(monitor.getStatistics("unknown-lock"));
    }

    @Test
    @DisplayName("Single acquisition is recorded")
    void singleAcquisition_recorded() {
        long start = monitor.beforeAcquire("lock-A");
        monitor.afterAcquire("lock-A", start);

        LockStatistics stats = monitor.getStatistics("lock-A");
        assertNotNull(stats);
        assertEquals(1, stats.acquisitionCount());
        assertEquals("lock-A", stats.lockName());
    }

    @Test
    @DisplayName("Multiple acquisitions accumulate count")
    void multipleAcquisitions_accumulateCount() {
        for (int i = 0; i < 10; i++) {
            long s = monitor.beforeAcquire("lock-B");
            monitor.afterAcquire("lock-B", s);
        }
        LockStatistics stats = monitor.getStatistics("lock-B");
        assertEquals(10, stats.acquisitionCount());
    }

    @Test
    @DisplayName("maxWaitNs is correctly tracked")
    void maxWait_trackedCorrectly() throws InterruptedException {
        long s1 = monitor.beforeAcquire("lock-C");
        monitor.afterAcquire("lock-C", s1);

        // Simulate longer wait
        long s2 = monitor.beforeAcquire("lock-C");
        Thread.sleep(2);   // at least 2ms wait
        monitor.afterAcquire("lock-C", s2);

        LockStatistics stats = monitor.getStatistics("lock-C");
        assertTrue(stats.maxWaitNs() >= stats.avgWaitNs(),
            "maxWait should be >= avgWait");
        assertTrue(stats.maxWaitMs() >= 0);
    }

    @Test
    @DisplayName("getAllStatistics returns all tracked locks")
    void getAllStatistics_returnsAll() {
        monitor.beforeAcquire("L1"); monitor.afterAcquire("L1", 0);
        monitor.beforeAcquire("L2"); monitor.afterAcquire("L2", 0);
        monitor.beforeAcquire("L3"); monitor.afterAcquire("L3", 0);

        Map<String, LockStatistics> all = monitor.getAllStatistics();
        assertEquals(3, all.size());
        assertTrue(all.containsKey("L1"));
        assertTrue(all.containsKey("L2"));
        assertTrue(all.containsKey("L3"));
    }

    @Test
    @DisplayName("reset clears all tracked locks")
    void reset_clearsAll() {
        monitor.beforeAcquire("LX"); monitor.afterAcquire("LX", 0);
        monitor.reset();
        assertTrue(monitor.getAllStatistics().isEmpty());
        assertNull(monitor.getStatistics("LX"));
    }

    // ── Thread-safety ─────────────────────────────────────────────────────────

    @Test
    @DisplayName("Concurrent recording from multiple threads is safe")
    @Timeout(10)
    void concurrentRecording_threadSafe() throws InterruptedException {
        int threads      = 8;
        int recordsEach  = 100;
        ExecutorService exec = Executors.newFixedThreadPool(threads);
        CountDownLatch done  = new CountDownLatch(threads);

        for (int i = 0; i < threads; i++) {
            exec.submit(() -> {
                for (int j = 0; j < recordsEach; j++) {
                    long s = monitor.beforeAcquire("shared-lock");
                    monitor.afterAcquire("shared-lock", s);
                }
                done.countDown();
            });
        }
        assertTrue(done.await(8, TimeUnit.SECONDS));
        exec.shutdownNow();

        LockStatistics stats = monitor.getStatistics("shared-lock");
        assertNotNull(stats);
        assertEquals((long) threads * recordsEach, stats.acquisitionCount());
    }

    // ── LockStatistics ────────────────────────────────────────────────────────

    @Test
    @DisplayName("LockStatistics contentionRate is 0 when no contention")
    void lockStats_contentionRate_zeroWhenNoContention() {
        LockStatistics ls = new LockStatistics("L", 10, 500_000L, 50_000L, 100_000L, 0);
        assertEquals(0.0, ls.contentionRate(), 0.001);
    }

    @Test
    @DisplayName("LockStatistics contentionRate 0.5 when half contended")
    void lockStats_contentionRate_half() {
        LockStatistics ls = new LockStatistics("L", 10, 5_000_000L, 500_000L, 2_000_000L, 5);
        assertEquals(0.5, ls.contentionRate(), 0.001);
    }

    @Test
    @DisplayName("LockStatistics avgWaitMs converts correctly")
    void lockStats_avgWaitMs() {
        LockStatistics ls = new LockStatistics("L", 2, 4_000_000L, 2_000_000L, 3_000_000L, 0);
        assertEquals(2.0, ls.avgWaitMs(), 0.001);
    }

    @Test
    @DisplayName("LockStatistics toString includes key fields")
    void lockStats_toString() {
        LockStatistics ls = new LockStatistics("my-lock", 5, 1_000_000L, 200_000L, 500_000L, 1);
        String s = ls.toString();
        assertTrue(s.contains("my-lock"));
        assertTrue(s.contains("acquisitions=5"));
    }
}
