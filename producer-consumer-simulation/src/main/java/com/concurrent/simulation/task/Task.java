package com.concurrent.simulation.task;

import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Immutable value object representing a unit of work in the simulation.
 *
 * <p>Each {@code Task} carries a unique ID, a priority level, a payload,
 * the ID of the producing thread, and timestamps that enable latency
 * measurement end-to-end.
 *
 * <p>Thread-safety: fully immutable after construction; safe to share across threads.
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public final class Task {

    /** Global monotonically-increasing sequence counter – lock-free. */
    private static final AtomicLong SEQUENCE = new AtomicLong(0);

    // ── Identity ──────────────────────────────────────────────────────────────
    private final long   sequenceNumber;
    private final String taskId;

    // ── Payload ───────────────────────────────────────────────────────────────
    private final TaskType type;
    private final int      priority;       // 1 (low) – 10 (high)
    private final String   payload;
    private final int      processingUnits; // simulated complexity

    // ── Provenance & timing ───────────────────────────────────────────────────
    private final String  producerId;
    private final Instant createdAt;
    private volatile Instant enqueuedAt;
    private volatile Instant dequeuedAt;
    private volatile Instant completedAt;

    /**
     * Constructs a Task with all required fields.
     *
     * @param type            logical type of work
     * @param priority        processing priority (1-10)
     * @param payload         raw data string
     * @param processingUnits simulated workload magnitude
     * @param producerId      identifier of the producing thread/actor
     */
    public Task(TaskType type, int priority, String payload,
                int processingUnits, String producerId) {
        this.sequenceNumber  = SEQUENCE.incrementAndGet();
        this.taskId          = "TASK-" + sequenceNumber + "-" + UUID.randomUUID().toString().substring(0, 8);
        this.type            = type;
        this.priority        = Math.max(1, Math.min(10, priority));
        this.payload         = payload;
        this.processingUnits = Math.max(1, processingUnits);
        this.producerId      = producerId;
        this.createdAt       = Instant.now();
    }

    // ── Lifecycle mutators (intentionally non-final fields) ───────────────────

    /** Called when the task is placed onto the buffer queue. */
    public void markEnqueued() { this.enqueuedAt = Instant.now(); }

    /** Called when a consumer removes the task from the buffer. */
    public void markDequeued() { this.dequeuedAt = Instant.now(); }

    /** Called when a consumer finishes processing the task. */
    public void markCompleted() { this.completedAt = Instant.now(); }

    // ── Latency helpers ───────────────────────────────────────────────────────

    /**
     * Returns queue-wait time in milliseconds: time between enqueue and dequeue.
     * @return wait time, or -1 if not yet dequeued
     */
    public long queueWaitMs() {
        if (enqueuedAt == null || dequeuedAt == null) return -1;
        return dequeuedAt.toEpochMilli() - enqueuedAt.toEpochMilli();
    }

    /**
     * Returns end-to-end latency in milliseconds: creation to completion.
     * @return total latency, or -1 if not yet completed
     */
    public long totalLatencyMs() {
        if (completedAt == null) return -1;
        return completedAt.toEpochMilli() - createdAt.toEpochMilli();
    }

    /** Returns processing time in milliseconds: dequeue to completion. */
    public long processingTimeMs() {
        if (dequeuedAt == null || completedAt == null) return -1;
        return completedAt.toEpochMilli() - dequeuedAt.toEpochMilli();
    }

    // ── Accessors ─────────────────────────────────────────────────────────────

    public long    getSequenceNumber()  { return sequenceNumber; }
    public String  getTaskId()          { return taskId; }
    public TaskType getType()           { return type; }
    public int     getPriority()        { return priority; }
    public String  getPayload()         { return payload; }
    public int     getProcessingUnits() { return processingUnits; }
    public String  getProducerId()      { return producerId; }
    public Instant getCreatedAt()       { return createdAt; }
    public Instant getEnqueuedAt()      { return enqueuedAt; }
    public Instant getDequeuedAt()      { return dequeuedAt; }
    public Instant getCompletedAt()     { return completedAt; }

    @Override
    public String toString() {
        return String.format("Task{id='%s', type=%s, priority=%d, units=%d, producer='%s'}",
                taskId, type, priority, processingUnits, producerId);
    }
}
