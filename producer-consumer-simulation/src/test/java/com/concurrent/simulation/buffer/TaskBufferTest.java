package com.concurrent.simulation.buffer;

import com.concurrent.simulation.task.Task;
import com.concurrent.simulation.task.TaskFactory;
import com.concurrent.simulation.task.TaskType;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

@DisplayName("TaskBuffer Implementations")
class TaskBufferTest {

    private static final int CAPACITY = 10;

    static Stream<TaskBuffer> bufferImplementations() {
        return Stream.of(
            new BoundedBlockingBuffer(CAPACITY),
            new SemaphoreBuffer(CAPACITY),
            new ReentrantLockBuffer(CAPACITY)
        );
    }

    private Task makeTask(String producerId) {
        return TaskFactory.create(TaskType.COMPUTE, 5, 1, producerId);
    }

    private void awaitTrue(long timeoutMs, java.util.function.BooleanSupplier cond)
            throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (!cond.getAsBoolean()) {
            if (System.currentTimeMillis() > deadline)
                fail("Condition not met within " + timeoutMs + "ms");
            Thread.sleep(30);
        }
    }

    // ── constructor validation ────────────────────────────────────────────────

    @Test @DisplayName("BoundedBlockingBuffer rejects non-positive capacity")
    void bounded_invalidCapacity_throws() {
        assertThrows(IllegalArgumentException.class, () -> new BoundedBlockingBuffer(0));
        assertThrows(IllegalArgumentException.class, () -> new BoundedBlockingBuffer(-1));
    }

    @Test @DisplayName("SemaphoreBuffer rejects non-positive capacity")
    void semaphore_invalidCapacity_throws() {
        assertThrows(IllegalArgumentException.class, () -> new SemaphoreBuffer(0));
    }

    @Test @DisplayName("ReentrantLockBuffer rejects non-positive capacity")
    void reentrantLock_invalidCapacity_throws() {
        assertThrows(IllegalArgumentException.class, () -> new ReentrantLockBuffer(0));
    }

    // ── basic semantics ───────────────────────────────────────────────────────

    @ParameterizedTest @MethodSource("bufferImplementations")
    @DisplayName("put then take returns same task")
    void putAndTake_returnsSameTask(TaskBuffer buffer) throws InterruptedException {
        Task task = makeTask("P0");
        buffer.put(task);
        Task retrieved = buffer.take();
        assertEquals(task.getTaskId(), retrieved.getTaskId());
    }

    @ParameterizedTest @MethodSource("bufferImplementations")
    @DisplayName("isEmpty returns true on empty buffer")
    void isEmpty_emptyBuffer(TaskBuffer buffer) {
        assertTrue(buffer.isEmpty());
        assertEquals(0, buffer.size());
    }

    @ParameterizedTest @MethodSource("bufferImplementations")
    @DisplayName("isFull returns true at capacity")
    void isFull_atCapacity(TaskBuffer buffer) throws InterruptedException {
        for (int i = 0; i < CAPACITY; i++) buffer.put(makeTask("P0"));
        assertTrue(buffer.isFull());
    }

    @ParameterizedTest @MethodSource("bufferImplementations")
    @DisplayName("size tracks elements correctly")
    void size_tracksElements(TaskBuffer buffer) throws InterruptedException {
        assertEquals(0, buffer.size());
        buffer.put(makeTask("P0"));
        assertEquals(1, buffer.size());
        buffer.put(makeTask("P0"));
        assertEquals(2, buffer.size());
        buffer.take();
        assertEquals(1, buffer.size());
    }

    @ParameterizedTest @MethodSource("bufferImplementations")
    @DisplayName("poll returns empty on empty buffer")
    void poll_emptyBuffer_returnsEmpty(TaskBuffer buffer) {
        assertTrue(buffer.poll().isEmpty());
    }

    @ParameterizedTest @MethodSource("bufferImplementations")
    @DisplayName("totalEnqueued and totalDequeued counters are accurate")
    void counters_accurate(TaskBuffer buffer) throws InterruptedException {
        buffer.put(makeTask("P0"));
        buffer.put(makeTask("P0"));
        buffer.take();
        assertEquals(2, buffer.totalEnqueued());
        assertEquals(1, buffer.totalDequeued());
    }

    @ParameterizedTest @MethodSource("bufferImplementations")
    @DisplayName("put null task throws NullPointerException")
    void put_null_throws(TaskBuffer buffer) {
        assertThrows(NullPointerException.class, () -> buffer.put(null));
    }

    // ── concurrency ───────────────────────────────────────────────────────────

    @ParameterizedTest @MethodSource("bufferImplementations")
    @DisplayName("Concurrent producers and consumers – no data loss")
    @Timeout(20)
    void concurrentProducersConsumers_noDataLoss(TaskBuffer buffer) throws Exception {
        int producers = 4, consumers = 4, tasksEach = 50;
        int total = producers * tasksEach;
        AtomicInteger consumed = new AtomicInteger(0);
        CountDownLatch pDone = new CountDownLatch(producers);
        AtomicInteger stop  = new AtomicInteger(0);
        CountDownLatch cDone = new CountDownLatch(consumers);
        ExecutorService exec = Executors.newFixedThreadPool(producers + consumers);

        for (int p = 0; p < producers; p++) {
            final int pid = p;
            exec.submit(() -> {
                try { for (int i = 0; i < tasksEach; i++) buffer.put(makeTask("P" + pid)); }
                catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                finally { pDone.countDown(); }
            });
        }
        for (int c = 0; c < consumers; c++) {
            exec.submit(() -> {
                try {
                    while (stop.get() == 0 || !buffer.isEmpty()) {
                        if (buffer.poll().isPresent()) consumed.incrementAndGet();
                        else Thread.sleep(1);
                    }
                } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
                finally { cDone.countDown(); }
            });
        }

        assertTrue(pDone.await(15, TimeUnit.SECONDS), "Producers timed out");
        stop.set(1);
        assertTrue(cDone.await(10, TimeUnit.SECONDS), "Consumers timed out");
        exec.shutdownNow();
        assertEquals(total, consumed.get());
    }

    @ParameterizedTest @MethodSource("bufferImplementations")
    @DisplayName("Producer blocks when buffer is full")
    @Timeout(8)
    void producer_blocksWhenFull(TaskBuffer buffer) throws Exception {
        for (int i = 0; i < CAPACITY; i++) buffer.put(makeTask("P0"));
        assertTrue(buffer.isFull());
        CountDownLatch started   = new CountDownLatch(1);
        CountDownLatch completed = new CountDownLatch(1);
        Thread producer = new Thread(() -> {
            try { started.countDown(); buffer.put(makeTask("P-extra")); completed.countDown(); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        });
        producer.start();
        assertTrue(started.await(2, TimeUnit.SECONDS));
        assertFalse(completed.await(200, TimeUnit.MILLISECONDS), "Producer should block");
        buffer.take();
        assertTrue(completed.await(3, TimeUnit.SECONDS), "Producer should unblock");
        producer.join(1_000);
    }

    // ── stress ────────────────────────────────────────────────────────────────

    @Test @DisplayName("Stress test: 10,000 tasks through BoundedBlockingBuffer") @Timeout(30)
    void stressTest_10000Tasks() throws Exception {
        int total = 10_000;
        TaskBuffer buffer = new BoundedBlockingBuffer(128);
        AtomicInteger produced = new AtomicInteger(0);
        AtomicInteger consumed = new AtomicInteger(0);
        CountDownLatch done = new CountDownLatch(1);

        new Thread(() -> {
            try {
                for (int i = 0; i < total; i++) {
                    produced.incrementAndGet();  // increment BEFORE put to avoid race
                    buffer.put(makeTask("S"));
                }
            }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }).start();

        new Thread(() -> {
            try { while (consumed.get() < total) { buffer.take(); consumed.incrementAndGet(); } done.countDown(); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }).start();

        assertTrue(done.await(25, TimeUnit.SECONDS));
        assertEquals(total, produced.get());
        assertEquals(total, consumed.get());
    }
}
