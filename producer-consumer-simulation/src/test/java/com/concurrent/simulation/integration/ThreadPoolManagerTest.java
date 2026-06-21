package com.concurrent.simulation.integration;

import com.concurrent.simulation.threadpool.ThreadPoolManager;
import org.junit.jupiter.api.*;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link ThreadPoolManager} and its inner {@link ThreadPoolManager.SimulationThreadFactory}.
 *
 * @author Concurrent Simulation Project
 */
@DisplayName("ThreadPoolManager Tests")
class ThreadPoolManagerTest {

    // ── Pool creation ──────────────────────────────────────────────────────────

    @Test
    @DisplayName("newFixedPool executes submitted tasks")
    @Timeout(10)
    void newFixedPool_executesTasks() throws InterruptedException {
        ExecutorService pool = ThreadPoolManager.newFixedPool("test-fixed", 4);
        CountDownLatch done  = new CountDownLatch(10);
        for (int i = 0; i < 10; i++) pool.submit(done::countDown);
        assertTrue(done.await(8, TimeUnit.SECONDS));
        ThreadPoolManager.shutdown(pool, "test-fixed", 5);
    }

    @Test
    @DisplayName("newCachedPool executes submitted tasks")
    @Timeout(10)
    void newCachedPool_executesTasks() throws InterruptedException {
        ExecutorService pool = ThreadPoolManager.newCachedPool("test-cached");
        CountDownLatch done  = new CountDownLatch(5);
        for (int i = 0; i < 5; i++) pool.submit(done::countDown);
        assertTrue(done.await(8, TimeUnit.SECONDS));
        ThreadPoolManager.shutdown(pool, "test-cached", 5);
    }

    @Test
    @DisplayName("newScheduledPool executes scheduled tasks")
    @Timeout(10)
    void newScheduledPool_executesScheduled() throws InterruptedException {
        ScheduledExecutorService pool = ThreadPoolManager.newScheduledPool("test-sched", 2);
        CountDownLatch done = new CountDownLatch(1);
        pool.schedule(done::countDown, 100, TimeUnit.MILLISECONDS);
        assertTrue(done.await(5, TimeUnit.SECONDS));
        ThreadPoolManager.shutdown(pool, "test-sched", 5);
    }

    @Test
    @DisplayName("newWorkStealingPool executes submitted tasks")
    @Timeout(10)
    void newWorkStealingPool_executesTasks() throws InterruptedException {
        ExecutorService pool = ThreadPoolManager.newWorkStealingPool("test-ws");
        CountDownLatch done  = new CountDownLatch(8);
        for (int i = 0; i < 8; i++) pool.submit(done::countDown);
        assertTrue(done.await(8, TimeUnit.SECONDS));
        ThreadPoolManager.shutdown(pool, "test-ws", 5);
    }

    // ── Shutdown ───────────────────────────────────────────────────────────────

    @Test
    @DisplayName("shutdown on null executor is safe")
    void shutdown_null_safe() {
        assertDoesNotThrow(() -> ThreadPoolManager.shutdown(null, "null-pool"));
    }

    @Test
    @DisplayName("shutdown on already-shutdown executor is safe")
    void shutdown_alreadyShutdown_safe() {
        ExecutorService pool = ThreadPoolManager.newFixedPool("test-double-shut", 2);
        pool.shutdown();
        assertDoesNotThrow(() -> ThreadPoolManager.shutdown(pool, "test-double-shut"));
    }

    @Test
    @DisplayName("metrics returns non-empty string for ThreadPoolExecutor")
    void metrics_returnsNonEmpty() {
        ExecutorService pool = ThreadPoolManager.newFixedPool("test-metrics", 2);
        try {
            String m = ThreadPoolManager.metrics(pool);
            assertNotNull(m);
            assertFalse(m.isBlank());
            assertTrue(m.contains("ThreadPool"));
        } finally {
            ThreadPoolManager.shutdown(pool, "test-metrics");
        }
    }

    @Test
    @DisplayName("metrics returns fallback string for non-ThreadPoolExecutor")
    void metrics_fallbackForNonTPE() {
        ExecutorService pool = Executors.newWorkStealingPool(2);
        try {
            String m = ThreadPoolManager.metrics(pool);
            assertNotNull(m);
            assertFalse(m.isBlank());
        } finally {
            ThreadPoolManager.shutdown(pool, "test-ws-fallback");
        }
    }

    // ── SimulationThreadFactory ────────────────────────────────────────────────

    @Test
    @DisplayName("SimulationThreadFactory names threads with prefix")
    void threadFactory_namedThreads() throws InterruptedException {
        ThreadPoolManager.SimulationThreadFactory factory =
            new ThreadPoolManager.SimulationThreadFactory("my-prefix");
        AtomicInteger correctNames = new AtomicInteger(0);
        CountDownLatch done = new CountDownLatch(3);

        for (int i = 0; i < 3; i++) {
            Thread t = factory.newThread(() -> {
                if (Thread.currentThread().getName().startsWith("my-prefix")) {
                    correctNames.incrementAndGet();
                }
                done.countDown();
            });
            t.start();
        }
        done.await(5, TimeUnit.SECONDS);
        assertEquals(3, correctNames.get());
    }

    @Test
    @DisplayName("SimulationThreadFactory threads are non-daemon")
    void threadFactory_nonDaemon() {
        ThreadPoolManager.SimulationThreadFactory factory =
            new ThreadPoolManager.SimulationThreadFactory("nd-test");
        Thread t = factory.newThread(() -> {});
        assertFalse(t.isDaemon());
    }

    @Test
    @DisplayName("SimulationThreadFactory threads have normal priority")
    void threadFactory_normalPriority() {
        ThreadPoolManager.SimulationThreadFactory factory =
            new ThreadPoolManager.SimulationThreadFactory("prio-test");
        Thread t = factory.newThread(() -> {});
        assertEquals(Thread.NORM_PRIORITY, t.getPriority());
    }

    @Test
    @DisplayName("SimulationThreadFactory sequential suffixes")
    void threadFactory_sequentialSuffixes() {
        ThreadPoolManager.SimulationThreadFactory factory =
            new ThreadPoolManager.SimulationThreadFactory("seq");
        Thread t0 = factory.newThread(() -> {});
        Thread t1 = factory.newThread(() -> {});
        Thread t2 = factory.newThread(() -> {});
        assertTrue(t0.getName().endsWith("-0"));
        assertTrue(t1.getName().endsWith("-1"));
        assertTrue(t2.getName().endsWith("-2"));
    }

    // ── PoolUtilisationTracker ─────────────────────────────────────────────────

    @Test
    @DisplayName("PoolUtilisationTracker averageUtilisation starts at zero")
    void utilisationTracker_startsAtZero() {
        ThreadPoolExecutor tpe = (ThreadPoolExecutor) ThreadPoolManager.newFixedPool("ut-test", 4);
        ThreadPoolManager.PoolUtilisationTracker tracker =
            new ThreadPoolManager.PoolUtilisationTracker(tpe);
        assertEquals(0.0, tracker.getAverageUtilisationPct(), 0.001);
        ThreadPoolManager.shutdown(tpe, "ut-test");
    }

    @Test
    @DisplayName("PoolUtilisationTracker sample increases sample count")
    @Timeout(5)
    void utilisationTracker_sampleIncreasesCount() throws InterruptedException {
        ThreadPoolExecutor tpe = (ThreadPoolExecutor) ThreadPoolManager.newFixedPool("ut-test2", 2);
        ThreadPoolManager.PoolUtilisationTracker tracker =
            new ThreadPoolManager.PoolUtilisationTracker(tpe);
        // Submit a task so poolSize > 0, enabling sample() to record
        CountDownLatch latch = new CountDownLatch(1);
        tpe.submit(() -> {
            try { latch.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        });
        Thread.sleep(50); // let thread start
        tracker.sample();
        tracker.sample();
        latch.countDown();
        assertEquals(2, tracker.getSampleCount());
        ThreadPoolManager.shutdown(tpe, "ut-test2");
    }
}
