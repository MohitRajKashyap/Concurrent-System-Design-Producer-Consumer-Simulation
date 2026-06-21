package com.concurrent.simulation.buffer;

import com.concurrent.simulation.task.Task;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * {@link TaskBuffer} implementation backed by a {@link ArrayBlockingQueue}.
 *
 * <h2>Concurrency Design</h2>
 * <ul>
 *   <li>{@link ArrayBlockingQueue} internally uses a {@link java.util.concurrent.locks.ReentrantLock}
 *       with two {@code Condition}s ({@code notEmpty}, {@code notFull}), achieving O(1) put/take.</li>
 *   <li>{@link AtomicLong} counters for enqueue/dequeue metrics – CAS, no contention.</li>
 *   <li>No additional synchronisation needed; all thread-safety is delegated to ABQ.</li>
 * </ul>
 *
 * <h2>Complexity</h2>
 * <ul>
 *   <li>put / take : O(1) amortised</li>
 *   <li>size       : O(1)</li>
 * </ul>
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public class BoundedBlockingBuffer implements TaskBuffer {

    private static final Logger log = LoggerFactory.getLogger(BoundedBlockingBuffer.class);

    private final BlockingQueue<Task> queue;
    private final int                 capacity;
    private final AtomicLong          totalEnqueued = new AtomicLong(0);
    private final AtomicLong          totalDequeued = new AtomicLong(0);

    /**
     * Constructs a buffer with the given maximum capacity.
     *
     * @param capacity maximum number of tasks; must be positive
     * @throws IllegalArgumentException if capacity {@code <= 0}
     */
    public BoundedBlockingBuffer(int capacity) {
        if (capacity <= 0) throw new IllegalArgumentException("Capacity must be positive, got: " + capacity);
        this.capacity = capacity;
        // fair=false gives better throughput; set true for strict FIFO ordering
        this.queue    = new ArrayBlockingQueue<>(capacity, false);
        log.info("BoundedBlockingBuffer initialised with capacity={}", capacity);
    }

    /**
     * {@inheritDoc}
     *
     * <p>Blocks the calling thread until space is available.
     * Stamps the task with its enqueue timestamp for latency tracking.
     */
    @Override
    public void put(Task task) throws InterruptedException {
        if (task == null) throw new NullPointerException("task must not be null");
        queue.put(task);           // blocks if full
        task.markEnqueued();
        long count = totalEnqueued.incrementAndGet();
        log.debug("Enqueued {} | queueSize={}/{} | totalEnqueued={}", task, queue.size(), capacity, count);
    }

    /**
     * {@inheritDoc}
     *
     * <p>Blocks the calling thread until a task is available.
     * Stamps the task with its dequeue timestamp for latency tracking.
     */
    @Override
    public Task take() throws InterruptedException {
        Task task = queue.take();  // blocks if empty
        task.markDequeued();
        long count = totalDequeued.incrementAndGet();
        log.debug("Dequeued {} | queueSize={}/{} | totalDequeued={}", task, queue.size(), capacity, count);
        return task;
    }

    /**
     * {@inheritDoc}
     *
     * <p>Non-blocking; returns immediately with an empty Optional if the queue is empty.
     */
    @Override
    public Optional<Task> poll() {
        Task task = queue.poll();
        if (task != null) {
            task.markDequeued();
            totalDequeued.incrementAndGet();
        }
        return Optional.ofNullable(task);
    }

    @Override public int  size()           { return queue.size(); }
    @Override public boolean isEmpty()     { return queue.isEmpty(); }
    @Override public boolean isFull()      { return queue.size() >= capacity; }
    @Override public int  capacity()       { return capacity; }
    @Override public long totalEnqueued()  { return totalEnqueued.get(); }
    @Override public long totalDequeued()  { return totalDequeued.get(); }

    @Override
    public String toString() {
        return String.format("BoundedBlockingBuffer{size=%d, capacity=%d, enqueued=%d, dequeued=%d}",
                queue.size(), capacity, totalEnqueued.get(), totalDequeued.get());
    }
}
