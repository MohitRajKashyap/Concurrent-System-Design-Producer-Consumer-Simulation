package com.concurrent.simulation.synchronization;

import org.junit.jupiter.api.*;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for synchronization primitives in the {@code synchronization} package.
 *
 * @author Concurrent Simulation Project
 */
@DisplayName("Synchronization Primitives Tests")
class SynchronizationTest {

    // ══════════════════════════════════════════════════════════════════════════
    // SynchronizedCounter
    // ══════════════════════════════════════════════════════════════════════════

    @Nested
    @DisplayName("SynchronizedCounter")
    class SynchronizedCounterTests {

        @Test
        @DisplayName("Initial value is zero by default")
        void initialValue_zero() {
            SynchronizedCounter c = new SynchronizedCounter("c1");
            assertEquals(0L, c.get());
        }

        @Test
        @DisplayName("Custom initial value is set correctly")
        void initialValue_custom() {
            SynchronizedCounter c = new SynchronizedCounter("c2", 42L);
            assertEquals(42L, c.get());
        }

        @Test
        @DisplayName("increment returns new value")
        void increment_returnsNewValue() {
            SynchronizedCounter c = new SynchronizedCounter("c3");
            assertEquals(1L, c.increment());
            assertEquals(2L, c.increment());
        }

        @Test
        @DisplayName("decrement returns new value")
        void decrement_returnsNewValue() {
            SynchronizedCounter c = new SynchronizedCounter("c4", 5L);
            assertEquals(4L, c.decrement());
        }

        @Test
        @DisplayName("add with positive delta")
        void add_positiveDelta() {
            SynchronizedCounter c = new SynchronizedCounter("c5");
            assertEquals(10L, c.add(10L));
        }

        @Test
        @DisplayName("add with negative delta (subtract)")
        void add_negativeDelta() {
            SynchronizedCounter c = new SynchronizedCounter("c6", 10L);
            assertEquals(7L, c.add(-3L));
        }

        @Test
        @DisplayName("reset returns previous value and sets to zero")
        void reset_returnsPreviousAndZero() {
            SynchronizedCounter c = new SynchronizedCounter("c7", 100L);
            assertEquals(100L, c.reset());
            assertEquals(0L, c.get());
        }

        @Test
        @DisplayName("compareAndSet succeeds when expected matches")
        void compareAndSet_succeeds() {
            SynchronizedCounter c = new SynchronizedCounter("c8", 5L);
            assertTrue(c.compareAndSet(5L, 99L));
            assertEquals(99L, c.get());
        }

        @Test
        @DisplayName("compareAndSet fails when expected does not match")
        void compareAndSet_fails() {
            SynchronizedCounter c = new SynchronizedCounter("c9", 5L);
            assertFalse(c.compareAndSet(99L, 0L));
            assertEquals(5L, c.get());
        }

        @Test
        @DisplayName("Concurrent increments produce exact count")
        @Timeout(10)
        void concurrent_increments_exact() throws InterruptedException {
            SynchronizedCounter counter = new SynchronizedCounter("concurrent");
            int threads = 10, incrementsEach = 1_000;
            CountDownLatch done = new CountDownLatch(threads);

            for (int i = 0; i < threads; i++) {
                new Thread(() -> {
                    for (int j = 0; j < incrementsEach; j++) counter.increment();
                    done.countDown();
                }).start();
            }
            done.await(8, TimeUnit.SECONDS);
            assertEquals((long) threads * incrementsEach, counter.get());
        }

        @Test
        @DisplayName("toString contains name and value")
        void toString_containsFields() {
            SynchronizedCounter c = new SynchronizedCounter("myCounter", 7L);
            String s = c.toString();
            assertTrue(s.contains("myCounter"));
            assertTrue(s.contains("7"));
        }
    }

    // ══════════════════════════════════════════════════════════════════════════
    // ReadWriteLockCache
    // ══════════════════════════════════════════════════════════════════════════

    @Nested
    @DisplayName("ReadWriteLockCache")
    class ReadWriteLockCacheTests {

        @Test
        @DisplayName("get on empty cache returns empty Optional")
        void get_empty_returnsEmpty() {
            ReadWriteLockCache<String, Integer> cache = new ReadWriteLockCache<>("test");
            assertTrue(cache.get("missing").isEmpty());
        }

        @Test
        @DisplayName("put then get returns value")
        void putThenGet_returnsValue() {
            ReadWriteLockCache<String, Integer> cache = new ReadWriteLockCache<>("test");
            cache.put("key", 42);
            assertEquals(42, cache.get("key").orElseThrow());
        }

        @Test
        @DisplayName("containsKey returns false for missing key")
        void containsKey_missing_false() {
            ReadWriteLockCache<String, String> cache = new ReadWriteLockCache<>("c");
            assertFalse(cache.containsKey("absent"));
        }

        @Test
        @DisplayName("containsKey returns true after put")
        void containsKey_present_true() {
            ReadWriteLockCache<String, String> cache = new ReadWriteLockCache<>("c");
            cache.put("k", "v");
            assertTrue(cache.containsKey("k"));
        }

        @Test
        @DisplayName("size tracks entries")
        void size_tracksEntries() {
            ReadWriteLockCache<Integer, String> cache = new ReadWriteLockCache<>("c");
            assertEquals(0, cache.size());
            cache.put(1, "a");
            cache.put(2, "b");
            assertEquals(2, cache.size());
            cache.remove(1);
            assertEquals(1, cache.size());
        }

        @Test
        @DisplayName("clear removes all entries")
        void clear_removesAll() {
            ReadWriteLockCache<String, String> cache = new ReadWriteLockCache<>("c");
            cache.put("a", "1"); cache.put("b", "2");
            cache.clear();
            assertEquals(0, cache.size());
        }

        @Test
        @DisplayName("computeIfAbsent only computes when key absent")
        void computeIfAbsent_onlyComputesOnce() {
            ReadWriteLockCache<String, String> cache = new ReadWriteLockCache<>("c");
            AtomicLong calls = new AtomicLong(0);
            cache.computeIfAbsent("k", () -> { calls.incrementAndGet(); return "v"; });
            cache.computeIfAbsent("k", () -> { calls.incrementAndGet(); return "v2"; });
            assertEquals(1L, calls.get());
            assertEquals("v", cache.get("k").orElseThrow());
        }

        @Test
        @DisplayName("Concurrent reads are allowed simultaneously")
        @Timeout(10)
        void concurrentReads_allowed() throws InterruptedException {
            ReadWriteLockCache<String, Integer> cache = new ReadWriteLockCache<>("c");
            cache.put("x", 1);
            int readers = 20;
            CountDownLatch done = new CountDownLatch(readers);
            AtomicLong errors = new AtomicLong(0);

            for (int i = 0; i < readers; i++) {
                new Thread(() -> {
                    try {
                        for (int j = 0; j < 100; j++) {
                            if (cache.get("x").orElse(0) != 1) errors.incrementAndGet();
                        }
                    } finally { done.countDown(); }
                }).start();
            }
            done.await(8, TimeUnit.SECONDS);
            assertEquals(0, errors.get());
        }
    }

    // ══════════════════════════════════════════════════════════════════════════
    // SemaphoreRateLimiter
    // ══════════════════════════════════════════════════════════════════════════

    @Nested
    @DisplayName("SemaphoreRateLimiter")
    class SemaphoreRateLimiterTests {

        @Test
        @DisplayName("tryAcquire succeeds when permits available")
        void tryAcquire_succeeds_whenPermitsAvailable() {
            SemaphoreRateLimiter limiter = new SemaphoreRateLimiter(100, 10);
            try {
                assertTrue(limiter.tryAcquire());
            } finally {
                limiter.shutdown();
            }
        }

        @Test
        @DisplayName("acquire increments acquire count")
        void acquire_incrementsCount() throws InterruptedException {
            SemaphoreRateLimiter limiter = new SemaphoreRateLimiter(1000, 100);
            try {
                limiter.acquire();
                limiter.acquire();
                assertEquals(2, limiter.getAcquireCount());
            } finally {
                limiter.shutdown();
            }
        }

        @Test
        @DisplayName("shutdown does not throw")
        void shutdown_noException() {
            SemaphoreRateLimiter limiter = new SemaphoreRateLimiter(10, 5);
            assertDoesNotThrow(limiter::shutdown);
        }
    }
}
