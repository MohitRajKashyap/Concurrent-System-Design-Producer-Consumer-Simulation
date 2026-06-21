package com.concurrent.simulation.deadlock;

import org.junit.jupiter.api.*;

import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link DeadlockDetector} – scheduling, detection callbacks, and recovery.
 */
@DisplayName("DeadlockDetector Tests")
class DeadlockDetectorTest {

    private WaitForGraph     graph;
    private DeadlockDetector detector;

    @BeforeEach void setUp()  { graph = new WaitForGraph(); }
    @AfterEach  void tearDown() { if (detector != null) detector.stop(); }

    // ── helpers ───────────────────────────────────────────────────────────────

    private void awaitTrue(long timeoutMs, java.util.function.BooleanSupplier cond)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (!cond.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline)
                fail("Condition not met within " + timeoutMs + "ms");
            Thread.sleep(40);
        }
    }

    // ── Tests ─────────────────────────────────────────────────────────────────

    @Test @DisplayName("Starts with zero runs and zero deadlocks")
    void initialState_zero() {
        detector = new DeadlockDetector(graph, 1_000);
        assertEquals(0, detector.getDetectionRuns());
        assertEquals(0, detector.getDeadlocksFound());
        assertTrue(detector.getEventHistory().isEmpty());
    }

    @Test @DisplayName("Run count accumulates after start") @Timeout(5)
    void afterStart_runsAccumulate() throws Exception {
        detector = new DeadlockDetector(graph, 100);
        detector.start(0);
        awaitTrue(3_000, () -> detector.getDetectionRuns() >= 3);
        assertTrue(detector.getDetectionRuns() >= 3);
    }

    @Test @DisplayName("Cycle detected → recovery invoked") @Timeout(5)
    void cycleInGraph_invokedRecovery() throws Exception {
        AtomicBoolean called = new AtomicBoolean(false);
        detector = new DeadlockDetector(graph, 100, cycle -> called.set(true));
        detector.start(0);
        graph.addEdge("Thread-A", "Thread-B");
        graph.addEdge("Thread-B", "Thread-A");
        awaitTrue(3_000, called::get);
        assertTrue(detector.getDeadlocksFound() >= 1);
        assertFalse(detector.getEventHistory().isEmpty());
    }

    @Test @DisplayName("No cycle → no recovery") @Timeout(5)
    void noCycle_noRecovery() throws InterruptedException {
        AtomicInteger calls = new AtomicInteger(0);
        detector = new DeadlockDetector(graph, 100, cycle -> calls.incrementAndGet());
        detector.start(0);
        graph.addEdge("A", "B");
        graph.addEdge("B", "C");
        Thread.sleep(500);
        assertEquals(0, calls.get());
        assertEquals(0, detector.getDeadlocksFound());
    }

    @Test @DisplayName("Recovery receives the cycle path") @Timeout(5)
    void recovery_receivesCyclePath() throws Exception {
        List<String> captured = new CopyOnWriteArrayList<>();
        detector = new DeadlockDetector(graph, 100, captured::addAll);
        detector.start(0);
        graph.addEdge("T1", "T2");
        graph.addEdge("T2", "T1");
        awaitTrue(3_000, () -> !captured.isEmpty());
        assertTrue(captured.contains("T1") || captured.contains("T2"));
    }

    @Test @DisplayName("Recovery exception does not crash detector") @Timeout(5)
    void recoveryThrows_detectorContinues() throws Exception {
        AtomicInteger count = new AtomicInteger(0);
        detector = new DeadlockDetector(graph, 100, cycle -> {
            count.incrementAndGet();
            throw new RuntimeException("recovery failure");
        });
        graph.addEdge("A", "B");
        graph.addEdge("B", "A");
        detector.start(0);
        awaitTrue(3_000, () -> count.get() >= 2);
        assertTrue(detector.getDetectionRuns() >= 2);
    }

    @Test @DisplayName("InterruptRecoveryStrategy: empty cycle is safe")
    void interruptRecovery_empty_safe() {
        assertDoesNotThrow(() -> new DeadlockDetector.InterruptRecoveryStrategy().recover(List.of()));
    }

    @Test @DisplayName("InterruptRecoveryStrategy: unknown thread is safe")
    void interruptRecovery_unknownThread_safe() {
        assertDoesNotThrow(() ->
            new DeadlockDetector.InterruptRecoveryStrategy().recover(List.of("no-such-thread-xyz")));
    }

    @Test @DisplayName("DeadlockEvent stored in history") @Timeout(5)
    void deadlockEvent_storedInHistory() throws Exception {
        detector = new DeadlockDetector(graph, 100);
        detector.start(0);
        graph.addEdge("X", "Y");
        graph.addEdge("Y", "X");
        awaitTrue(3_000, () -> !detector.getEventHistory().isEmpty());
        DeadlockDetector.DeadlockEvent ev = detector.getEventHistory().get(0);
        assertNotNull(ev.detectedAt);
        assertFalse(ev.cyclePath.isEmpty());
        assertNotNull(ev.graphSnapshot);
    }
}
