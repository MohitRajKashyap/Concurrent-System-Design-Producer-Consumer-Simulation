package com.concurrent.simulation.task;

/**
 * Enumeration of task categories supported by the simulation.
 *
 * <p>Each type carries a descriptive label and a base processing cost
 * (in milliseconds) that consumers use to simulate realistic workloads.
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public enum TaskType {

    /** CPU-bound computation task. */
    COMPUTE("Compute", 5),

    /** Simulated I/O operation (disk / network). */
    IO("I/O", 20),

    /** In-memory data transformation. */
    TRANSFORM("Transform", 8),

    /** Validation / schema-check task. */
    VALIDATE("Validate", 3),

    /** Outbound notification (email, webhook, etc.). */
    NOTIFY("Notify", 12),

    /** Database write operation. */
    PERSIST("Persist", 15),

    /** Cache eviction or refresh. */
    CACHE("Cache", 2);

    private final String label;
    private final int    baseProcessingMs;

    TaskType(String label, int baseProcessingMs) {
        this.label            = label;
        this.baseProcessingMs = baseProcessingMs;
    }

    /** Human-readable label. */
    public String getLabel() { return label; }

    /**
     * Approximate base cost, in milliseconds, for processing this task type.
     * Consumers multiply this by the task's {@code processingUnits}.
     */
    public int getBaseProcessingMs() { return baseProcessingMs; }
}
