package com.concurrent.simulation.integration;

import com.concurrent.simulation.buffer.BoundedBlockingBuffer;
import com.concurrent.simulation.buffer.ReentrantLockBuffer;
import com.concurrent.simulation.buffer.SemaphoreBuffer;
import com.concurrent.simulation.buffer.TaskBuffer;
import com.concurrent.simulation.task.Task;
import com.concurrent.simulation.task.TaskFactory;
import com.concurrent.simulation.task.TaskType;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Focused race-condition and thread-safety tests.
 *
 * <p>Each test deliberately applies high concurrency pressure to expose
 * potential issues: lost updates, data corruption, ordering violations.
 *
 * @author Concurrent Simulation Project
 */
@DisplayName("Race Condition and Thread Safety Tests")
class ThreadSafetyTest {

    // ── Race condition: simultaneous puts near capacity ───────────────────────

    @Test
    @DisplayName("No capacity overflow under concurrent puts")
    @Timeout(15)
    void concurrentPuts_noCapacityOverflow() throws InterruptedException {
        int capacity = 10;
        TaskBuffer buffer = new BoundedBlockingBuffer(capacity);
        int producers = 8;
        int producerTasks = 100;
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done  = new CountDownLatch(producers);
        AtomicInteger maxObservedSize = new AtomicInteger(0);

        for (int i = 0; i < producers; i++) {
            new Thread(() -> {
                try {
                    start.await();
                    for (int j = 0; j < producerTasks; j++) {
                        buffer.put(makeTask());
                        int sz = buffer.size();
                        maxObservedSize.updateAndGet(cur -> Math.max(cur, sz));
                        // Non-blocking drain to prevent deadlock
                        if (buffer.isFull()) buffer.poll();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            }).start();
        }

        start.countDown();
        assertTrue(done.await(12, TimeUnit.SECONDS));
        assertTrue(maxObservedSize.get() <= capacity,
            "Queue size " + maxObservedSize.get() + " exceeded capacity " + capacity);
    }

    // ── Race condition: concurrent put + take ─────────────────────────────────

    @Test
    @DisplayName("No task is counted twice under concurrent put/take")
    @Timeout(20)
    void concurrentPutTake_noDoubleCounting() throws InterruptedException {
        int capacity   = 32;
        int totalTasks = 1_000;
        TaskBuffer buffer = new BoundedBlockingBuffer(capacity);
        AtomicLong produced = new AtomicLong(0);
        AtomicLong consumed = new AtomicLong(0);
        Set<String> seenIds = Collections.synchronizedSet(new HashSet<>());

        CountDownLatch producerDone = new CountDownLatch(1);

        Thread producer = new Thread(() -> {
            try {
                for (int i = 0; i < totalTasks; i++) {
                    buffer.put(makeTask());
                    produced.incrementAndGet();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                producerDone.countDown();
            }
        });

        int consumerCount = 4;
        CountDownLatch consumersDone = new CountDownLatch(consumerCount);
        AtomicInteger stopFlag = new AtomicInteger(0);

        for (int i = 0; i < consumerCount; i++) {
            new Thread(() -> {
                try {
                    while (stopFlag.get() == 0 || !buffer.isEmpty()) {
                        buffer.poll().ifPresent(task -> {
                            boolean added = seenIds.add(task.getTaskId());
                            assertTrue(added, "Task ID seen twice: " + task.getTaskId());
                            consumed.incrementAndGet();
                        });
                    }
                } finally {
                    consumersDone.countDown();
                }
            }).start();
        }

        producer.start();
        assertTrue(producerDone.await(15, TimeUnit.SECONDS));
        stopFlag.set(1);
        assertTrue(consumersDone.await(10, TimeUnit.SECONDS));

        assertEquals(totalTasks, produced.get());
        assertEquals(seenIds.size(), consumed.get(), "Consumed count must match unique IDs");
    }

    // ── All three buffer implementations under identical load ─────────────────

    @ParameterizedTest(name = "{displayName} [{index}] {0}")
    @org.junit.jupiter.params.provider.MethodSource("allBuffers")
    @DisplayName("All buffers: no data loss with 4 producers × 4 consumers × 100 tasks")
    @Timeout(30)
    void allBuffers_noDataLoss(TaskBuffer buffer) throws InterruptedException {
        int producers = 4, consumers = 4, tasksEach = 100;
        int expected  = producers * tasksEach;
        AtomicInteger consumedCount = new AtomicInteger(0);
        CountDownLatch producersDone = new CountDownLatch(producers);
        AtomicInteger stopFlag = new AtomicInteger(0);
        CountDownLatch consumersDone = new CountDownLatch(consumers);

        for (int p = 0; p < producers; p++) {
            new Thread(() -> {
                try {
                    for (int i = 0; i < tasksEach; i++) buffer.put(makeTask());
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    producersDone.countDown();
                }
            }).start();
        }
        for (int c = 0; c < consumers; c++) {
            new Thread(() -> {
                try {
                    while (stopFlag.get() == 0 || !buffer.isEmpty()) {
                        buffer.poll().ifPresent(t -> consumedCount.incrementAndGet());
                        Thread.sleep(1);
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    consumersDone.countDown();
                }
            }).start();
        }

        assertTrue(producersDone.await(20, TimeUnit.SECONDS));
        stopFlag.set(1);
        assertTrue(consumersDone.await(10, TimeUnit.SECONDS));
        assertEquals(expected, consumedCount.get());
    }

    static java.util.stream.Stream<TaskBuffer> allBuffers() {
        return java.util.stream.Stream.of(
            new BoundedBlockingBuffer(32),
            new SemaphoreBuffer(32),
            new ReentrantLockBuffer(32)
        );
    }

    // ── AtomicLong sequence uniqueness ────────────────────────────────────────

    @Test
    @DisplayName("Task sequence numbers are globally unique across threads")
    @Timeout(10)
    void taskSequenceNumbers_globallyUnique() throws InterruptedException {
        int threads = 8, tasksEach = 500;
        Set<Long> seqs = Collections.synchronizedSet(new HashSet<>());
        CountDownLatch done = new CountDownLatch(threads);

        for (int i = 0; i < threads; i++) {
            new Thread(() -> {
                try {
                    for (int j = 0; j < tasksEach; j++) {
                        Task t = makeTask();
                        boolean unique = seqs.add(t.getSequenceNumber());
                        assertTrue(unique, "Sequence number collision: " + t.getSequenceNumber());
                    }
                } finally {
                    done.countDown();
                }
            }).start();
        }
        assertTrue(done.await(8, TimeUnit.SECONDS));
        assertEquals((long) threads * tasksEach, seqs.size());
    }

    // ── Helper ────────────────────────────────────────────────────────────────

    private Task makeTask() {
        return TaskFactory.create(TaskType.COMPUTE, 5, 1, "race-test");
    }
}
