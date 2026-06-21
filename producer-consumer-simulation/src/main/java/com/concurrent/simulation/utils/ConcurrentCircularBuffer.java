package com.concurrent.simulation.utils;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Lock-free bounded circular buffer backed by an array and two
 * {@link AtomicLong} sequence counters (head and tail).
 *
 * <h2>Algorithm (Single-Producer Single-Consumer SPSC)</h2>
 * <pre>
 *   head – next slot to write (producer advances)
 *   tail – next slot to read  (consumer advances)
 *   size  – power-of-two capacity (enables fast modulo via bitwise AND)
 *
 *   Full  : head - tail == capacity
 *   Empty : head == tail
 * </pre>
 *
 * <p>This implementation is SPSC-safe (one producer, one consumer).
 * For MPMC use {@link java.util.concurrent.ArrayBlockingQueue} instead.
 *
 * <h2>Why power-of-two capacity?</h2>
 * <p>{@code index = sequence & (capacity - 1)} is equivalent to
 * {@code sequence % capacity} but executes in a single CPU instruction.
 *
 * <h2>Complexity</h2>
 * <ul>
 *   <li>offer / poll : O(1) – no locks, no GC pressure</li>
 * </ul>
 *
 * @param <T> element type
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public class ConcurrentCircularBuffer<T> {

    private final Object[]    buffer;
    private final int         mask;      // capacity - 1 for bitwise modulo
    private final AtomicLong  head = new AtomicLong(0);   // write position
    private final AtomicLong  tail = new AtomicLong(0);   // read position

    /**
     * Constructs a circular buffer with the next power-of-two capacity >= {@code requestedCapacity}.
     *
     * @param requestedCapacity minimum buffer size; will be rounded up to power of two
     */
    public ConcurrentCircularBuffer(int requestedCapacity) {
        int capacity = nextPowerOfTwo(requestedCapacity);
        this.buffer  = new Object[capacity];
        this.mask    = capacity - 1;
    }

    /**
     * Attempts to insert an element without blocking.
     *
     * @param item element to insert (must not be null)
     * @return {@code true} if inserted; {@code false} if the buffer is full
     */
    public boolean offer(T item) {
        if (item == null) throw new NullPointerException("item must not be null");
        long h = head.get();
        long t = tail.get();
        if (h - t >= buffer.length) return false;    // full
        buffer[(int)(h & mask)] = item;
        head.lazySet(h + 1);                         // ordered store (cheaper than volatile write)
        return true;
    }

    /**
     * Retrieves and removes the head element without blocking.
     *
     * @return the head element, or {@code null} if empty
     */
    @SuppressWarnings("unchecked")
    public T poll() {
        long t = tail.get();
        if (t >= head.get()) return null;            // empty
        T item = (T) buffer[(int)(t & mask)];
        buffer[(int)(t & mask)] = null;              // GC help
        tail.lazySet(t + 1);
        return item;
    }

    /** @return {@code true} if the buffer is empty */
    public boolean isEmpty()    { return head.get() == tail.get(); }

    /** @return {@code true} if the buffer is full */
    public boolean isFull()     { return head.get() - tail.get() >= buffer.length; }

    /** @return current number of elements */
    public int size()           { return (int) Math.max(0, head.get() - tail.get()); }

    /** @return maximum capacity */
    public int capacity()       { return buffer.length; }

    // ── Private helpers ───────────────────────────────────────────────────────

    private static int nextPowerOfTwo(int v) {
        if (v <= 1) return 1;
        int n = Integer.highestOneBit(v - 1) << 1;
        return n <= 0 ? Integer.MAX_VALUE / 2 + 1 : n;
    }
}
