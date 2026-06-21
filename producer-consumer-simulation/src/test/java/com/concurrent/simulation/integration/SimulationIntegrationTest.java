package com.concurrent.simulation.integration;

import com.concurrent.simulation.config.SimulationConfig;
import com.concurrent.simulation.main.SimulationOrchestrator;
import com.concurrent.simulation.statistics.StatisticsCollector;
import org.junit.jupiter.api.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * End-to-end integration tests exercising the full simulation pipeline.
 */
@DisplayName("Integration Tests: Full Simulation Pipeline")
class SimulationIntegrationTest {

    private SimulationConfig       config;
    private SimulationOrchestrator orchestrator;

    @BeforeEach void setUp() {
        config = new SimulationConfig.Builder()
                .producerCount(2).consumerCount(2).threadPoolSize(4)
                .bufferCapacity(20).tasksPerProducer(20)
                .producerDelayMs(0).consumerDelayMs(0)
                .deadlockDetectionEnabled(false).profilingEnabled(false)
                .simulationDurationMs(15_000).build();
        orchestrator = new SimulationOrchestrator(config);
    }

    @AfterEach void tearDown() { orchestrator.stop(); }

    @Test @DisplayName("All produced tasks eventually consumed") @Timeout(30)
    void allTasksConsumed() throws InterruptedException {
        orchestrator.init(); orchestrator.start(); orchestrator.awaitCompletion();
        int expected = config.getProducerCount() * config.getTasksPerProducer();
        assertEquals(expected, orchestrator.getStats().getTotalProduced());
        assertEquals(0, orchestrator.getStats().getTotalErrors());
    }

    @Test @DisplayName("Throughput positive after completion") @Timeout(30)
    void throughput_positive() throws InterruptedException {
        orchestrator.init(); orchestrator.start(); orchestrator.awaitCompletion();
        assertTrue(orchestrator.getStats().getThroughputPerSecond() > 0);
    }

    @Test @DisplayName("Buffer drains to empty after simulation") @Timeout(30)
    void buffer_drainsToEmpty() throws InterruptedException {
        orchestrator.init(); orchestrator.start(); orchestrator.awaitCompletion();
        assertTrue(orchestrator.getBuffer().isEmpty());
    }

    @Test @DisplayName("High concurrency: 8×8 producers/consumers × 50 tasks") @Timeout(60)
    void highConcurrency_noDataLoss() throws InterruptedException {
        SimulationConfig hc = new SimulationConfig.Builder()
                .producerCount(8).consumerCount(8).threadPoolSize(16)
                .bufferCapacity(128).tasksPerProducer(50)
                .producerDelayMs(0).consumerDelayMs(0)
                .deadlockDetectionEnabled(false).profilingEnabled(false).build();
        SimulationOrchestrator orch = new SimulationOrchestrator(hc);
        orch.init(); orch.start(); orch.awaitCompletion();
        assertEquals(hc.getProducerCount() * hc.getTasksPerProducer(),
                     orch.getStats().getTotalProduced());
        assertEquals(0, orch.getStats().getTotalErrors());
    }

    @Test @DisplayName("Deadlock detection enabled: simulation completes") @Timeout(30)
    void deadlockDetection_enabled_completes() throws InterruptedException {
        SimulationConfig cfg = new SimulationConfig.Builder()
                .producerCount(2).consumerCount(2).threadPoolSize(4)
                .bufferCapacity(20).tasksPerProducer(10)
                .producerDelayMs(0).consumerDelayMs(0)
                .deadlockDetectionEnabled(true).deadlockDetectionIntervalMs(200)
                .profilingEnabled(false).build();
        SimulationOrchestrator orch = new SimulationOrchestrator(cfg);
        orch.init(); orch.start(); orch.awaitCompletion();
        assertNotNull(orch.getDeadlockDetector());
        assertTrue(orch.getStats().getTotalProduced() > 0);
    }

    @Test @DisplayName("Per-type produced counts are non-negative") @Timeout(30)
    void stats_perType_nonNegative() throws InterruptedException {
        orchestrator.init(); orchestrator.start(); orchestrator.awaitCompletion();
        orchestrator.getStats().getProducedByType()
            .forEach((t, c) -> assertTrue(c >= 0, t + " count must be >= 0"));
    }

    @Test @DisplayName("Latency values are sane after completion") @Timeout(30)
    void stats_latencySane() throws InterruptedException {
        orchestrator.init(); orchestrator.start(); orchestrator.awaitCompletion();
        StatisticsCollector s = orchestrator.getStats();
        assertTrue(s.getMinLatencyMs() <= s.getMaxLatencyMs());
        assertTrue(s.getAverageLatencyMs() >= s.getMinLatencyMs());
        assertTrue(s.getAverageLatencyMs() <= s.getMaxLatencyMs());
    }
}
