package com.concurrent.simulation.buffer;

import com.concurrent.simulation.task.Task;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * {@link TaskBuffer} implementation using {@link ReentrantLock} with two
 * {@link Condition} variables — the idiomatic Java way to implement monitor-style
 * producer-consumer synchronisation.
 *
 * <h2>Why ReentrantLock over synchronized?</h2>
 * <ul>
 *   <li>Fine-grained {@code Condition}s: {@code notFull} only signals producers;
 *       {@code notEmpty} only signals consumers – no spurious wakeups.</li>
 *   <li>Trylock / timed-lock support without deadlock risk.</li>
 *   <li>Fair-mode option ensures FIFO ordering of waiting threads.</li>
 *   <li>Lock acquisition metrics exposed via {@link ReentrantLock#getQueueLength()}.</li>
 * </ul>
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
public class ReentrantLockBuffer implements TaskBuffer {

    private static final Logger log = LoggerFactory.getLogger(ReentrantLockBuffer.class);

    private final Deque<Task>     buffer;
    private final int             capacity;
    private final ReentrantLock   lock;
    private final Condition       notFull;
    private final Condition       notEmpty;
    private final AtomicLong      totalEnqueued = new AtomicLong(0);
    private final AtomicLong      totalDequeued = new AtomicLong(0);

    /**
     * @param capacity maximum buffer size
     * @param fair     {@code true} for FIFO thread ordering (lower throughput, no starvation)
     */
    public ReentrantLockBuffer(int capacity, boolean fair) {
        if (capacity <= 0) throw new IllegalArgumentException("Capacity must be positive");
        this.capacity = capacity;
        this.buffer   = new ArrayDeque<>(capacity);
        this.lock     = new ReentrantLock(fair);
        this.notFull  = lock.newCondition();
        this.notEmpty = lock.newCondition();
        log.info("ReentrantLockBuffer initialised: capacity={}, fair={}", capacity, fair);
    }

    /** Convenience constructor with fair=false (higher throughput default). */
    public ReentrantLockBuffer(int capacity) { this(capacity, false); }

    /**
     * {@inheritDoc}
     *
     * <p>Uses {@code notFull.await()} to park the producer thread when the buffer
     * is at capacity, and {@code notEmpty.signal()} to wake exactly one consumer.
     */
    @Override
    public void put(Task task) throws InterruptedException {
        if (task == null) throw new NullPointerException("task must not be null");

        lock.lockInterruptibly();      // acquire with interrupt support
        try {
            while (buffer.size() >= capacity) {
                log.debug("Buffer full ({}/{}); producer parking on notFull", buffer.size(), capacity);
                notFull.await();       // atomically releases lock and parks
            }
            buffer.addLast(task);
            task.markEnqueued();
            totalEnqueued.incrementAndGet();
            log.debug("ReentrantLockBuffer PUT {} | size={}/{}", task, buffer.size(), capacity);
            notEmpty.signal();         // wake one waiting consumer
        } finally {
            lock.unlock();
        }
    }

    /**
     * {@inheritDoc}
     *
     * <p>Uses {@code notEmpty.await()} to park the consumer, and
     * {@code notFull.signal()} to wake one producer after removal.
     */
    @Override
    public Task take() throws InterruptedException {
        lock.lockInterruptibly();
        try {
            while (buffer.isEmpty()) {
                log.debug("Buffer empty; consumer parking on notEmpty");
                notEmpty.await();
            }
            Task task = buffer.removeFirst();
            task.markDequeued();
            totalDequeued.incrementAndGet();
            log.debug("ReentrantLockBuffer TAKE {} | size={}/{}", task, buffer.size(), capacity);
            notFull.signal();          // wake one waiting producer
            return task;
        } finally {
            lock.unlock();
        }
    }

    /** {@inheritDoc} Non-blocking poll via {@code tryLock}. */
    @Override
    public Optional<Task> poll() {
        if (!lock.tryLock()) return Optional.empty();
        try {
            if (buffer.isEmpty()) return Optional.empty();
            Task task = buffer.removeFirst();
            task.markDequeued();
            totalDequeued.incrementAndGet();
            notFull.signal();
            return Optional.of(task);
        } finally {
            lock.unlock();
        }
    }

    /** Returns how many threads are queued waiting on the lock. */
    public int getLockQueueLength() { return lock.getQueueLength(); }

    /** Returns hold count for the lock (useful in re-entrant scenarios). */
    public int getLockHoldCount()   { return lock.getHoldCount(); }

    @Override
    public int size() {
        lock.lock();
        try { return buffer.size(); }
        finally { lock.unlock(); }
    }

    @Override
    public boolean isEmpty() {
        lock.lock();
        try { return buffer.isEmpty(); }
        finally { lock.unlock(); }
    }

    @Override
    public boolean isFull() {
        lock.lock();
        try { return buffer.size() >= capacity; }
        finally { lock.unlock(); }
    }

    @Override public int  capacity()       { return capacity; }
    @Override public long totalEnqueued()  { return totalEnqueued.get(); }
    @Override public long totalDequeued()  { return totalDequeued.get(); }
}
