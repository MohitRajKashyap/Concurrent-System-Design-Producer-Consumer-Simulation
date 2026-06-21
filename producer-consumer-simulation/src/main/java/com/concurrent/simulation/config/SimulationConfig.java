package com.concurrent.simulation.config;

/**
 * Central configuration for the producer-consumer simulation.
 *
 * <p>Uses the Builder pattern to provide a fluent, immutable configuration object.
 * All tunable parameters are centralized here to support easy benchmarking
 * across different thread pool sizes and buffer capacities.
 *
 * <p>Design Pattern: Builder (GOF Creational)
 * SOLID: Single Responsibility – configuration only; Open/Closed – extendable via builder.
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public final class SimulationConfig {

    // ── Thread-pool sizing ────────────────────────────────────────────────────
    private final int producerCount;
    private final int consumerCount;
    private final int threadPoolSize;

    // ── Buffer / queue ────────────────────────────────────────────────────────
    private final int bufferCapacity;

    // ── Task generation ───────────────────────────────────────────────────────
    private final int tasksPerProducer;
    private final long producerDelayMs;
    private final long consumerDelayMs;

    // ── Deadlock detection ────────────────────────────────────────────────────
    private final long deadlockDetectionIntervalMs;
    private final boolean deadlockDetectionEnabled;

    // ── Profiling / benchmarking ──────────────────────────────────────────────
    private final long simulationDurationMs;
    private final boolean profilingEnabled;
    private final String reportOutputDir;

    private SimulationConfig(Builder builder) {
        this.producerCount                = builder.producerCount;
        this.consumerCount                = builder.consumerCount;
        this.threadPoolSize               = builder.threadPoolSize;
        this.bufferCapacity               = builder.bufferCapacity;
        this.tasksPerProducer             = builder.tasksPerProducer;
        this.producerDelayMs              = builder.producerDelayMs;
        this.consumerDelayMs              = builder.consumerDelayMs;
        this.deadlockDetectionIntervalMs  = builder.deadlockDetectionIntervalMs;
        this.deadlockDetectionEnabled     = builder.deadlockDetectionEnabled;
        this.simulationDurationMs         = builder.simulationDurationMs;
        this.profilingEnabled             = builder.profilingEnabled;
        this.reportOutputDir              = builder.reportOutputDir;
    }

    // ── Factory methods ───────────────────────────────────────────────────────

    /** Returns a sensible default configuration for quick start. */
    public static SimulationConfig defaultConfig() {
        return new Builder().build();
    }

    /** Returns a high-concurrency configuration suitable for stress testing. */
    public static SimulationConfig highConcurrencyConfig() {
        return new Builder()
                .producerCount(16)
                .consumerCount(16)
                .threadPoolSize(32)
                .bufferCapacity(512)
                .tasksPerProducer(500)
                .producerDelayMs(0)
                .consumerDelayMs(0)
                .simulationDurationMs(30_000)
                .build();
    }

    // ── Accessors ─────────────────────────────────────────────────────────────

    public int getProducerCount()                   { return producerCount; }
    public int getConsumerCount()                   { return consumerCount; }
    public int getThreadPoolSize()                  { return threadPoolSize; }
    public int getBufferCapacity()                  { return bufferCapacity; }
    public int getTasksPerProducer()                { return tasksPerProducer; }
    public long getProducerDelayMs()                { return producerDelayMs; }
    public long getConsumerDelayMs()                { return consumerDelayMs; }
    public long getDeadlockDetectionIntervalMs()    { return deadlockDetectionIntervalMs; }
    public boolean isDeadlockDetectionEnabled()     { return deadlockDetectionEnabled; }
    public long getSimulationDurationMs()           { return simulationDurationMs; }
    public boolean isProfilingEnabled()             { return profilingEnabled; }
    public String getReportOutputDir()              { return reportOutputDir; }

    @Override
    public String toString() {
        return "SimulationConfig{" +
               "producers=" + producerCount +
               ", consumers=" + consumerCount +
               ", threadPool=" + threadPoolSize +
               ", bufferCapacity=" + bufferCapacity +
               ", tasksPerProducer=" + tasksPerProducer +
               ", producerDelayMs=" + producerDelayMs +
               ", consumerDelayMs=" + consumerDelayMs +
               ", deadlockDetection=" + deadlockDetectionEnabled +
               ", durationMs=" + simulationDurationMs +
               ", profiling=" + profilingEnabled +
               '}';
    }

    // ── Builder ───────────────────────────────────────────────────────────────

    /**
     * Fluent builder for {@link SimulationConfig}.
     * All fields have sane defaults so callers only override what they need.
     */
    public static final class Builder {

        private int    producerCount               = 4;
        private int    consumerCount               = 4;
        private int    threadPoolSize              = 8;
        private int    bufferCapacity              = 100;
        private int    tasksPerProducer            = 100;
        private long   producerDelayMs             = 10;
        private long   consumerDelayMs             = 15;
        private long   deadlockDetectionIntervalMs = 5_000;
        private boolean deadlockDetectionEnabled   = true;
        private long   simulationDurationMs        = 10_000;
        private boolean profilingEnabled           = true;
        private String reportOutputDir             = "reports";

        public Builder producerCount(int v)                  { producerCount = v;               return this; }
        public Builder consumerCount(int v)                  { consumerCount = v;               return this; }
        public Builder threadPoolSize(int v)                 { threadPoolSize = v;              return this; }
        public Builder bufferCapacity(int v)                 { bufferCapacity = v;              return this; }
        public Builder tasksPerProducer(int v)               { tasksPerProducer = v;            return this; }
        public Builder producerDelayMs(long v)               { producerDelayMs = v;             return this; }
        public Builder consumerDelayMs(long v)               { consumerDelayMs = v;             return this; }
        public Builder deadlockDetectionIntervalMs(long v)   { deadlockDetectionIntervalMs = v; return this; }
        public Builder deadlockDetectionEnabled(boolean v)   { deadlockDetectionEnabled = v;    return this; }
        public Builder simulationDurationMs(long v)          { simulationDurationMs = v;        return this; }
        public Builder profilingEnabled(boolean v)           { profilingEnabled = v;            return this; }
        public Builder reportOutputDir(String v)             { reportOutputDir = v;             return this; }

        public SimulationConfig build() {
            validate();
            return new SimulationConfig(this);
        }

        private void validate() {
            if (producerCount < 1)    throw new IllegalArgumentException("producerCount must be >= 1");
            if (consumerCount < 1)    throw new IllegalArgumentException("consumerCount must be >= 1");
            if (bufferCapacity < 1)   throw new IllegalArgumentException("bufferCapacity must be >= 1");
            if (tasksPerProducer < 1) throw new IllegalArgumentException("tasksPerProducer must be >= 1");
        }
    }
}
