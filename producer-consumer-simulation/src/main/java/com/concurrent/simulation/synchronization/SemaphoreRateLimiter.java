package com.concurrent.simulation.synchronization;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.Semaphore;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Token-bucket rate limiter implemented with a {@link Semaphore}.
 *
 * <h2>Algorithm</h2>
 * <pre>
 *   - A Semaphore holds at most {@code capacity} permits (tokens).
 *   - Callers acquire() a token before proceeding; this blocks if no tokens available.
 *   - A background scheduler releases new tokens at {@code permitsPerSecond} rate.
 *   - {@link Semaphore#drainPermits()} on each refill prevents permit accumulation
 *     beyond the burst capacity.
 * </pre>
 *
 * <h2>Why Semaphore?</h2>
 * <p>A Semaphore's counting permit model maps directly onto the token-bucket concept:
 * permits = tokens; acquire = consume; release = refill.
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public class SemaphoreRateLimiter {

    private static final Logger log = LoggerFactory.getLogger(SemaphoreRateLimiter.class);

    private final Semaphore               semaphore;
    private final int                     capacity;
    private final int                     permitsPerSecond;
    private final ScheduledExecutorService refillScheduler;
    private final AtomicLong              acquireCount = new AtomicLong(0);
    private final AtomicLong              blockedCount = new AtomicLong(0);

    /**
     * Constructs a rate limiter.
     *
     * @param permitsPerSecond max throughput (tokens added per second)
     * @param burstCapacity    max tokens that can accumulate (burst size)
     */
    public SemaphoreRateLimiter(int permitsPerSecond, int burstCapacity) {
        this.capacity         = burstCapacity;
        this.permitsPerSecond = permitsPerSecond;
        // Start with full burst capacity
        this.semaphore        = new Semaphore(burstCapacity, true);
        this.refillScheduler  = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "rate-limiter-refill");
            t.setDaemon(true);
            return t;
        });

        // Refill at 10ms intervals (permitsPerSecond / 100 per interval)
        int permitsPerInterval = Math.max(1, permitsPerSecond / 100);
        this.refillScheduler.scheduleAtFixedRate(
            () -> refill(permitsPerInterval), 10, 10, TimeUnit.MILLISECONDS);

        log.info("SemaphoreRateLimiter started: rate={}/s, burst={}", permitsPerSecond, burstCapacity);
    }

    /**
     * Acquires a single token, blocking until one is available.
     *
     * @throws InterruptedException if the thread is interrupted while waiting
     */
    public void acquire() throws InterruptedException {
        if (!semaphore.tryAcquire()) {
            blockedCount.incrementAndGet();
            semaphore.acquire();
        }
        acquireCount.incrementAndGet();
    }

    /**
     * Attempts to acquire a token without blocking.
     *
     * @return {@code true} if a token was available and consumed
     */
    public boolean tryAcquire() {
        boolean acquired = semaphore.tryAcquire();
        if (acquired) acquireCount.incrementAndGet();
        return acquired;
    }

    /** Stops the refill scheduler. */
    public void shutdown() {
        refillScheduler.shutdownNow();
        log.info("SemaphoreRateLimiter stopped. acquired={}, blocked={}", acquireCount.get(), blockedCount.get());
    }

    public int     getAvailablePermits() { return semaphore.availablePermits(); }
    public long    getAcquireCount()     { return acquireCount.get(); }
    public long    getBlockedCount()     { return blockedCount.get(); }

    // ── Private helpers ───────────────────────────────────────────────────────

    private void refill(int count) {
        int current = semaphore.availablePermits();
        int toAdd   = Math.min(count, capacity - current);
        if (toAdd > 0) semaphore.release(toAdd);
    }
}
