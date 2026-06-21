package com.concurrent.simulation.deadlock;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.locks.ReentrantLock;

/**
 * Represents a lockable resource in the simulation's resource-allocation graph.
 *
 * <p>Each {@code Resource} wraps a {@link ReentrantLock} and exposes its
 * current holder so the {@link WaitForGraph} can track edge relationships:
 * <pre>
 *   Thread A holds Resource R1 and waits for Resource R2
 *   Thread B holds Resource R2 and waits for Resource R1
 *   → deadlock cycle: A → R1 → B → R2 → A
 * </pre>
 *
 * <h2>Thread Safety</h2>
 * {@code holderThread} is {@code volatile} – written under lock, read potentially
 * without lock for graph traversal. This is safe because graph traversal only
 * needs a consistent snapshot, not strict atomicity.
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public class Resource {

    private static final Logger log = LoggerFactory.getLogger(Resource.class);

    private final String        resourceId;
    private final ReentrantLock lock;

    /** Thread currently holding this resource; null if unowned. */
    private volatile Thread     holderThread;

    /**
     * @param resourceId unique identifier for this resource
     * @param fair       whether the underlying lock is fair (FIFO)
     */
    public Resource(String resourceId, boolean fair) {
        this.resourceId = resourceId;
        this.lock       = new ReentrantLock(fair);
    }

    /** Convenience constructor (non-fair lock). */
    public Resource(String resourceId) { this(resourceId, false); }

    // ── Locking ───────────────────────────────────────────────────────────────

    /**
     * Acquires this resource, blocking until it is available.
     * Records the acquiring thread as the holder.
     *
     * @throws InterruptedException if the calling thread is interrupted
     */
    public void acquire() throws InterruptedException {
        log.debug("Thread [{}] attempting to acquire Resource [{}]",
                  Thread.currentThread().getName(), resourceId);
        lock.lockInterruptibly();
        holderThread = Thread.currentThread();
        log.debug("Thread [{}] acquired Resource [{}]",
                  Thread.currentThread().getName(), resourceId);
    }

    /**
     * Attempts a non-blocking acquisition.
     *
     * @return {@code true} if acquired; {@code false} if unavailable
     */
    public boolean tryAcquire() {
        boolean acquired = lock.tryLock();
        if (acquired) holderThread = Thread.currentThread();
        return acquired;
    }

    /**
     * Releases this resource.
     * @throws IllegalMonitorStateException if the calling thread does not hold the lock
     */
    public void release() {
        holderThread = null;
        lock.unlock();
        log.debug("Thread [{}] released Resource [{}]",
                  Thread.currentThread().getName(), resourceId);
    }

    // ── Inspection ────────────────────────────────────────────────────────────

    /** @return the ID of this resource */
    public String getResourceId() { return resourceId; }

    /** @return the thread currently holding this resource, or {@code null} */
    public Thread getHolderThread() { return holderThread; }

    /** @return {@code true} if this resource is currently locked */
    public boolean isLocked() { return lock.isLocked(); }

    /** @return number of threads queued waiting for this lock */
    public int getQueueLength() { return lock.getQueueLength(); }

    /** @return hold count (> 1 indicates re-entrant acquisition) */
    public int getHoldCount() { return lock.getHoldCount(); }

    @Override
    public String toString() {
        Thread holder = holderThread;
        return String.format("Resource{id='%s', locked=%b, holder='%s', queue=%d}",
                resourceId, lock.isLocked(),
                holder != null ? holder.getName() : "none",
                lock.getQueueLength());
    }
}
