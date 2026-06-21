package com.concurrent.simulation.synchronization;

/**
 * Thread-safe counter using Java's intrinsic {@code synchronized} keyword.
 *
 * <p>Demonstrates the classic synchronized-block pattern, explicitly showing
 * the monitor-lock lifecycle that underpins every Java {@code Object}.
 *
 * <h2>When to use {@code synchronized} vs {@link java.util.concurrent.locks.ReentrantLock}</h2>
 * <ul>
 *   <li>Use {@code synchronized} for simple mutual-exclusion with no timeout/tryLock needs.</li>
 *   <li>Use {@link java.util.concurrent.locks.ReentrantLock} when you need:
 *       timed locking, interruptible locking, fairness control, or multiple Conditions.</li>
 *   <li>For simple counters prefer {@link java.util.concurrent.atomic.AtomicLong} –
 *       it is lock-free and faster under low contention.</li>
 * </ul>
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public class SynchronizedCounter {

    /** The intrinsic lock of {@code this} guards this field. */
    private long value;
    private final String name;

    /** Timestamp of last reset, volatile for cheap visibility without locking. */
    private volatile long lastResetMs = System.currentTimeMillis();

    public SynchronizedCounter(String name) {
        this(name, 0L);
    }

    public SynchronizedCounter(String name, long initialValue) {
        this.name  = name;
        this.value = initialValue;
    }

    // ── Mutators – all synchronized on 'this' ────────────────────────────────

    /**
     * Increments the counter by 1.
     *
     * @return the new value after increment
     */
    public synchronized long increment() {
        return ++value;
    }

    /**
     * Decrements the counter by 1.
     *
     * @return the new value after decrement
     */
    public synchronized long decrement() {
        return --value;
    }

    /**
     * Adds {@code delta} to the counter.
     *
     * @param delta amount to add (may be negative)
     * @return the new value
     */
    public synchronized long add(long delta) {
        value += delta;
        return value;
    }

    /**
     * Resets the counter to zero.
     *
     * @return the previous value
     */
    public synchronized long reset() {
        long prev     = value;
        value         = 0;
        lastResetMs   = System.currentTimeMillis();
        return prev;
    }

    /**
     * Compares and conditionally sets the value – demonstrates
     * a compound check-then-act inside a synchronized block.
     *
     * @param expected the expected current value
     * @param update   the new value to set if expectation matches
     * @return {@code true} if the update was applied
     */
    public synchronized boolean compareAndSet(long expected, long update) {
        if (value == expected) {
            value = update;
            return true;
        }
        return false;
    }

    // ── Accessor ──────────────────────────────────────────────────────────────

    /**
     * Returns the current value. Synchronization ensures a consistent read
     * (happens-before with any prior write).
     */
    public synchronized long get() { return value; }

    public String getName()         { return name; }
    public long   getLastResetMs()  { return lastResetMs; }

    @Override
    public synchronized String toString() {
        return String.format("SynchronizedCounter{name='%s', value=%d}", name, value);
    }
}
