package com.concurrent.simulation.buffer;

import com.concurrent.simulation.task.Task;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Optional;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Alternative {@link TaskBuffer} implementation using dual {@link Semaphore}s
 * and a {@code synchronized} critical section – the classic textbook approach
 * for bounding producer and consumer access.
 *
 * <h2>Synchronisation Mechanism</h2>
 * <pre>
 *   emptySlots  – counting semaphore initialised to capacity.
 *                 Producers acquire() before adding; consumers release() after removing.
 *   filledSlots – counting semaphore initialised to 0.
 *                 Consumers acquire() before removing; producers release() after adding.
 *   mutex       – binary semaphore (or synchronized block) protecting the deque.
 * </pre>
 *
 * <p>This demonstrates the classical semaphore-based solution described in
 * Dijkstra's original producer-consumer formulation.
 *
 * <h2>Complexity</h2>
 * <ul>
 *   <li>put / take : O(1)</li>
 *   <li>size       : O(1)</li>
 * </ul>
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public class SemaphoreBuffer implements TaskBuffer {

    private static final Logger log = LoggerFactory.getLogger(SemaphoreBuffer.class);

    private final Deque<Task> buffer;
    private final int         capacity;

    /** Controls how many producers may add concurrently (bounded by free slots). */
    private final Semaphore emptySlots;

    /** Controls how many consumers may remove concurrently (bounded by filled slots). */
    private final Semaphore filledSlots;

    /** Binary semaphore used as a mutex to guard the critical section. */
    private final Semaphore mutex = new Semaphore(1, true);

    private final AtomicLong totalEnqueued = new AtomicLong(0);
    private final AtomicLong totalDequeued = new AtomicLong(0);

    /**
     * @param capacity maximum buffer size; must be positive
     */
    public SemaphoreBuffer(int capacity) {
        if (capacity <= 0) throw new IllegalArgumentException("Capacity must be positive");
        this.capacity    = capacity;
        this.buffer      = new ArrayDeque<>(capacity);
        this.emptySlots  = new Semaphore(capacity, true);   // fair ordering
        this.filledSlots = new Semaphore(0,        true);
        log.info("SemaphoreBuffer initialised with capacity={}", capacity);
    }

    /**
     * {@inheritDoc}
     *
     * <p>Algorithm:
     * <ol>
     *   <li>Acquire {@code emptySlots} – blocks if buffer full.</li>
     *   <li>Acquire {@code mutex}      – exclusive access to deque.</li>
     *   <li>Add task to deque.</li>
     *   <li>Release {@code mutex}.</li>
     *   <li>Release {@code filledSlots} – signals a waiting consumer.</li>
     * </ol>
     */
    @Override
    public void put(Task task) throws InterruptedException {
        if (task == null) throw new NullPointerException("task must not be null");

        emptySlots.acquire();    // block if no room
        mutex.acquire();         // enter critical section
        try {
            buffer.addLast(task);
            task.markEnqueued();
            totalEnqueued.incrementAndGet();
            log.debug("SemaphoreBuffer PUT {} | size={}", task, buffer.size());
        } finally {
            mutex.release();     // always release mutex
        }
        filledSlots.release();   // signal consumer
    }

    /**
     * {@inheritDoc}
     *
     * <p>Algorithm mirrors {@link #put} with roles reversed.
     */
    @Override
    public Task take() throws InterruptedException {
        filledSlots.acquire();   // block if empty
        mutex.acquire();
        Task task;
        try {
            task = buffer.removeFirst();
            task.markDequeued();
            totalDequeued.incrementAndGet();
            log.debug("SemaphoreBuffer TAKE {} | size={}", task, buffer.size());
        } finally {
            mutex.release();
        }
        emptySlots.release();    // signal producer
        return task;
    }

    /**
     * {@inheritDoc}
     *
     * <p>Non-blocking; uses {@link Semaphore#tryAcquire()} so it never waits.
     */
    @Override
    public Optional<Task> poll() {
        if (!filledSlots.tryAcquire()) return Optional.empty();
        try {
            mutex.acquire();
        } catch (InterruptedException e) {
            filledSlots.release();
            Thread.currentThread().interrupt();
            return Optional.empty();
        }
        Task task;
        try {
            task = buffer.isEmpty() ? null : buffer.removeFirst();
            if (task != null) {
                task.markDequeued();
                totalDequeued.incrementAndGet();
            }
        } finally {
            mutex.release();
        }
        if (task != null) emptySlots.release();
        else filledSlots.release(); // put back if we got nothing
        return Optional.ofNullable(task);
    }

    @Override
    public synchronized int size() {
        try {
            mutex.acquire();
            return buffer.size();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return 0;
        } finally {
            mutex.release();
        }
    }

    @Override public boolean isEmpty()    { return filledSlots.availablePermits() == 0; }
    @Override public boolean isFull()     { return emptySlots.availablePermits()  == 0; }
    @Override public int     capacity()   { return capacity; }
    @Override public long totalEnqueued() { return totalEnqueued.get(); }
    @Override public long totalDequeued() { return totalDequeued.get(); }
}
