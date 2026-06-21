package com.concurrent.simulation.buffer;

import com.concurrent.simulation.task.Task;

import java.util.Optional;

/**
 * Abstraction over the bounded shared buffer between producers and consumers.
 *
 * <p>Implementations must be <em>thread-safe</em> and must block the calling
 * thread when the buffer is full (on put) or empty (on take), honouring
 * back-pressure semantics.
 *
 * <p>SOLID – Interface Segregation: this interface exposes only what callers need;
 * producers use {@link #put}, consumers use {@link #take}, monitors use the query methods.
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public interface TaskBuffer {

    /**
     * Inserts a task into the buffer, blocking until space is available.
     *
     * @param task task to enqueue (must not be {@code null})
     * @throws InterruptedException if the thread is interrupted while waiting
     */
    void put(Task task) throws InterruptedException;

    /**
     * Retrieves and removes the next task, blocking until one is available.
     *
     * @return the next task
     * @throws InterruptedException if the thread is interrupted while waiting
     */
    Task take() throws InterruptedException;

    /**
     * Attempts to retrieve a task without blocking.
     *
     * @return an {@link Optional} containing the task, or empty if the buffer is empty
     */
    Optional<Task> poll();

    /** Returns the current number of tasks waiting in the buffer. */
    int size();

    /** Returns {@code true} if the buffer contains no tasks. */
    boolean isEmpty();

    /** Returns {@code true} if the buffer has reached its capacity. */
    boolean isFull();

    /** Returns the maximum number of tasks the buffer can hold. */
    int capacity();

    /** Returns the total number of tasks ever enqueued since creation. */
    long totalEnqueued();

    /** Returns the total number of tasks ever dequeued since creation. */
    long totalDequeued();
}
