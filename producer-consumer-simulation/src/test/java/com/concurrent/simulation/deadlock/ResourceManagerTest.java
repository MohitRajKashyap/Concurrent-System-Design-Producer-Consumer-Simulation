package com.concurrent.simulation.deadlock;

import org.junit.jupiter.api.*;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link Resource} and {@link ResourceManager}.
 *
 * @author Concurrent Simulation Project
 */
@DisplayName("Resource and ResourceManager Tests")
class ResourceManagerTest {

    private WaitForGraph    graph;
    private ResourceManager manager;

    @BeforeEach
    void setUp() {
        graph   = new WaitForGraph();
        manager = new ResourceManager(graph);
    }

    // ── Resource ──────────────────────────────────────────────────────────────

    @Test
    @DisplayName("Resource is not locked initially")
    void resource_initiallyUnlocked() {
        Resource r = new Resource("R1");
        assertFalse(r.isLocked());
        assertNull(r.getHolderThread());
        assertEquals(0, r.getQueueLength());
    }

    @Test
    @DisplayName("Resource locked after acquire")
    void resource_lockedAfterAcquire() throws InterruptedException {
        Resource r = new Resource("R2");
        r.acquire();
        try {
            assertTrue(r.isLocked());
            assertEquals(Thread.currentThread(), r.getHolderThread());
        } finally {
            r.release();
        }
    }

    @Test
    @DisplayName("Resource unlocked after release")
    void resource_unlockedAfterRelease() throws InterruptedException {
        Resource r = new Resource("R3");
        r.acquire();
        r.release();
        assertFalse(r.isLocked());
        assertNull(r.getHolderThread());
    }

    @Test
    @DisplayName("tryAcquire returns false when locked by another thread")
    @Timeout(5)
    void tryAcquire_returnsFalseWhenLocked() throws Exception {
        Resource r = new Resource("R4");
        CountDownLatch held    = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);

        Thread holder = new Thread(() -> {
            try {
                r.acquire();
                held.countDown();
                release.await();
                r.release();
            } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        });
        holder.start();
        held.await(2, TimeUnit.SECONDS);

        assertFalse(r.tryAcquire(), "tryAcquire should fail when locked by another thread");

        release.countDown();
        holder.join(2_000);
    }

    @Test
    @DisplayName("Resource toString includes key state")
    void resource_toString_containsState() throws InterruptedException {
        Resource r = new Resource("MY-RES");
        r.acquire();
        try {
            String s = r.toString();
            assertTrue(s.contains("MY-RES"));
            assertTrue(s.contains("locked=true"));
        } finally {
            r.release();
        }
    }

    // ── ResourceManager ───────────────────────────────────────────────────────

    @Test
    @DisplayName("register and retrieve resource")
    void register_andRetrieve() {
        Resource r = new Resource("R-MGR-1");
        manager.register(r);
        assertSame(r, manager.getResource("R-MGR-1"));
    }

    @Test
    @DisplayName("Duplicate registration throws")
    void duplicateRegister_throws() {
        Resource r = new Resource("R-DUP");
        manager.register(r);
        assertThrows(IllegalArgumentException.class, () -> manager.register(r));
    }

    @Test
    @DisplayName("Unregistered resource returns null")
    void unregistered_returnsNull() {
        assertNull(manager.getResource("does-not-exist"));
    }

    @Test
    @DisplayName("requestResource acquires and releaseResource releases")
    void requestAndRelease_workCorrectly() throws InterruptedException {
        Resource r = new Resource("R-REQ");
        manager.register(r);

        String threadName = Thread.currentThread().getName();
        manager.requestResource(threadName, r);
        try {
            assertTrue(r.isLocked());
            assertEquals(Thread.currentThread(), r.getHolderThread());
        } finally {
            manager.releaseResource(threadName, r);
        }
        assertFalse(r.isLocked());
    }

    @Test
    @DisplayName("requestResource adds WFG edge when blocked")
    @Timeout(5)
    void requestResource_addsWFGEdge() throws Exception {
        Resource r = new Resource("R-WFG");
        CountDownLatch held    = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);

        Thread holder = new Thread(() -> {
            try {
                r.acquire();
                held.countDown();
                release.await();
                r.release();
            } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }, "holder-thread");
        holder.start();
        held.await(2, TimeUnit.SECONDS);

        // waiter will try to acquire – blocked
        AtomicBoolean waiterDone = new AtomicBoolean(false);
        Thread waiter = new Thread(() -> {
            try {
                manager.requestResource("waiter-thread", r);
                waiterDone.set(true);
                r.release();
            } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }, "waiter-thread");
        waiter.start();

        Thread.sleep(100);  // let waiter block
        // WFG edge should exist: waiter → holder
        assertTrue(graph.edgeCount() >= 1 || !r.isLocked() /* race */);

        release.countDown();
        holder.join(2_000);
        waiter.join(2_000);
        assertTrue(waiterDone.get());
    }

    @Test
    @DisplayName("getAllResources returns all registered resources")
    void getAllResources_returnsAll() {
        manager.register(new Resource("A"));
        manager.register(new Resource("B"));
        manager.register(new Resource("C"));
        assertEquals(3, manager.getAllResources().size());
    }
}
