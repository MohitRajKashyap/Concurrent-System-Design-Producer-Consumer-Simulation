package com.concurrent.simulation.integration;

import com.concurrent.simulation.config.SimulationConfig;
import org.junit.jupiter.api.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link SimulationConfig} and its {@link SimulationConfig.Builder}.
 *
 * @author Concurrent Simulation Project
 */
@DisplayName("SimulationConfig Tests")
class SimulationConfigTest {

    @Test
    @DisplayName("defaultConfig has sensible values")
    void defaultConfig_sensibleValues() {
        SimulationConfig c = SimulationConfig.defaultConfig();
        assertTrue(c.getProducerCount()     >= 1);
        assertTrue(c.getConsumerCount()     >= 1);
        assertTrue(c.getThreadPoolSize()    >= 1);
        assertTrue(c.getBufferCapacity()    >= 1);
        assertTrue(c.getTasksPerProducer()  >= 1);
        assertTrue(c.getSimulationDurationMs() > 0);
        assertNotNull(c.getReportOutputDir());
    }

    @Test
    @DisplayName("highConcurrencyConfig has large thread counts")
    void highConcurrencyConfig_largeThreadCounts() {
        SimulationConfig c = SimulationConfig.highConcurrencyConfig();
        assertTrue(c.getProducerCount() >= 8);
        assertTrue(c.getConsumerCount() >= 8);
        assertTrue(c.getThreadPoolSize() >= 16);
    }

    @Test
    @DisplayName("Builder overrides are applied correctly")
    void builder_overridesApplied() {
        SimulationConfig c = new SimulationConfig.Builder()
                .producerCount(7)
                .consumerCount(3)
                .threadPoolSize(10)
                .bufferCapacity(50)
                .tasksPerProducer(200)
                .producerDelayMs(5)
                .consumerDelayMs(8)
                .deadlockDetectionEnabled(false)
                .profilingEnabled(false)
                .reportOutputDir("/tmp/reports")
                .build();

        assertEquals(7,        c.getProducerCount());
        assertEquals(3,        c.getConsumerCount());
        assertEquals(10,       c.getThreadPoolSize());
        assertEquals(50,       c.getBufferCapacity());
        assertEquals(200,      c.getTasksPerProducer());
        assertEquals(5L,       c.getProducerDelayMs());
        assertEquals(8L,       c.getConsumerDelayMs());
        assertFalse(c.isDeadlockDetectionEnabled());
        assertFalse(c.isProfilingEnabled());
        assertEquals("/tmp/reports", c.getReportOutputDir());
    }

    @Test
    @DisplayName("Builder rejects producerCount < 1")
    void builder_invalidProducerCount_throws() {
        assertThrows(IllegalArgumentException.class, () ->
            new SimulationConfig.Builder().producerCount(0).build());
    }

    @Test
    @DisplayName("Builder rejects consumerCount < 1")
    void builder_invalidConsumerCount_throws() {
        assertThrows(IllegalArgumentException.class, () ->
            new SimulationConfig.Builder().consumerCount(-1).build());
    }

    @Test
    @DisplayName("Builder rejects bufferCapacity < 1")
    void builder_invalidBufferCapacity_throws() {
        assertThrows(IllegalArgumentException.class, () ->
            new SimulationConfig.Builder().bufferCapacity(0).build());
    }

    @Test
    @DisplayName("Builder rejects tasksPerProducer < 1")
    void builder_invalidTasksPerProducer_throws() {
        assertThrows(IllegalArgumentException.class, () ->
            new SimulationConfig.Builder().tasksPerProducer(0).build());
    }

    @Test
    @DisplayName("toString includes key fields")
    void toString_includesKeyFields() {
        SimulationConfig c = SimulationConfig.defaultConfig();
        String s = c.toString();
        assertTrue(s.contains("producers="));
        assertTrue(s.contains("consumers="));
        assertTrue(s.contains("bufferCapacity="));
    }
}
