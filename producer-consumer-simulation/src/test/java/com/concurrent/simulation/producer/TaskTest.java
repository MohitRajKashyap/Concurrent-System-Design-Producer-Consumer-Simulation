package com.concurrent.simulation.task;

import org.junit.jupiter.api.*;

import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link Task}, {@link TaskFactory}, and {@link TaskType}.
 *
 * @author Concurrent Simulation Project
 */
@DisplayName("Task Domain Model Tests")
class TaskTest {

    // ══════════════════════════════════════════════════════════════════════════
    // Task
    // ══════════════════════════════════════════════════════════════════════════

    @Nested
    @DisplayName("Task")
    class TaskTests {

        @Test
        @DisplayName("Task has non-null ID after construction")
        void task_hasNonNullId() {
            Task t = TaskFactory.create(TaskType.COMPUTE, 5, 1, "P0");
            assertNotNull(t.getTaskId());
            assertFalse(t.getTaskId().isBlank());
        }

        @Test
        @DisplayName("Task sequence numbers are monotonically increasing")
        void task_sequenceNumbers_monotonic() {
            Task t1 = TaskFactory.create(TaskType.IO, 3, 2, "P1");
            Task t2 = TaskFactory.create(TaskType.IO, 3, 2, "P1");
            assertTrue(t2.getSequenceNumber() > t1.getSequenceNumber());
        }

        @Test
        @DisplayName("Priority is clamped to [1, 10]")
        void task_priority_clamped() {
            Task tLow  = new Task(TaskType.COMPUTE, -5,  "payload", 1, "P");
            Task tHigh = new Task(TaskType.COMPUTE, 999, "payload", 1, "P");
            assertEquals(1,  tLow.getPriority());
            assertEquals(10, tHigh.getPriority());
        }

        @Test
        @DisplayName("Processing units clamped to minimum 1")
        void task_processingUnits_minOne() {
            Task t = new Task(TaskType.COMPUTE, 5, "p", 0, "P");
            assertEquals(1, t.getProcessingUnits());
        }

        @Test
        @DisplayName("Timestamps are null before marking")
        void task_timestamps_nullInitially() {
            Task t = TaskFactory.create(TaskType.CACHE, 1, 1, "P");
            assertNull(t.getEnqueuedAt());
            assertNull(t.getDequeuedAt());
            assertNull(t.getCompletedAt());
        }

        @Test
        @DisplayName("markEnqueued sets enqueuedAt")
        void task_markEnqueued_setsTimestamp() throws InterruptedException {
            Task t = TaskFactory.create(TaskType.CACHE, 1, 1, "P");
            Thread.sleep(1);
            t.markEnqueued();
            assertNotNull(t.getEnqueuedAt());
            assertTrue(t.getEnqueuedAt().isAfter(t.getCreatedAt())
                    || t.getEnqueuedAt().equals(t.getCreatedAt()));
        }

        @Test
        @DisplayName("queueWaitMs returns -1 before dequeue")
        void task_queueWaitMs_minusOneBeforeDequeue() {
            Task t = TaskFactory.create(TaskType.IO, 5, 1, "P");
            t.markEnqueued();
            assertEquals(-1L, t.queueWaitMs());
        }

        @Test
        @DisplayName("queueWaitMs non-negative after full lifecycle")
        void task_queueWaitMs_nonNegativeAfterLifecycle() throws InterruptedException {
            Task t = TaskFactory.create(TaskType.IO, 5, 1, "P");
            t.markEnqueued();
            Thread.sleep(2);
            t.markDequeued();
            assertTrue(t.queueWaitMs() >= 0);
        }

        @Test
        @DisplayName("totalLatencyMs returns -1 before completion")
        void task_totalLatencyMs_minusOneBeforeCompletion() {
            Task t = TaskFactory.create(TaskType.VALIDATE, 5, 1, "P");
            assertEquals(-1L, t.totalLatencyMs());
        }

        @Test
        @DisplayName("totalLatencyMs non-negative after markCompleted")
        void task_totalLatencyMs_nonNegativeAfterCompletion() throws InterruptedException {
            Task t = TaskFactory.create(TaskType.VALIDATE, 5, 1, "P");
            t.markEnqueued();
            Thread.sleep(1);
            t.markDequeued();
            Thread.sleep(1);
            t.markCompleted();
            assertTrue(t.totalLatencyMs() >= 0);
        }

        @Test
        @DisplayName("toString contains taskId and type")
        void task_toString() {
            Task t = TaskFactory.create(TaskType.PERSIST, 7, 3, "P42");
            String s = t.toString();
            assertTrue(s.contains(t.getTaskId()));
            assertTrue(s.contains("PERSIST"));
        }
    }

    // ══════════════════════════════════════════════════════════════════════════
    // TaskFactory
    // ══════════════════════════════════════════════════════════════════════════

    @Nested
    @DisplayName("TaskFactory")
    class TaskFactoryTests {

        @Test
        @DisplayName("createRandom produces non-null task")
        void createRandom_nonNull() {
            assertNotNull(TaskFactory.createRandom("producer-0"));
        }

        @Test
        @DisplayName("createRandom assigns correct producerId")
        void createRandom_correctProducerId() {
            Task t = TaskFactory.createRandom("my-producer");
            assertEquals("my-producer", t.getProducerId());
        }

        @Test
        @DisplayName("createRandom priority is in [1,10]")
        void createRandom_priorityInRange() {
            for (int i = 0; i < 50; i++) {
                Task t = TaskFactory.createRandom("P");
                assertTrue(t.getPriority() >= 1 && t.getPriority() <= 10);
            }
        }

        @Test
        @DisplayName("create with explicit params sets all fields")
        void create_explicitParams() {
            Task t = TaskFactory.create(TaskType.NOTIFY, 8, 5, "P-explicit");
            assertEquals(TaskType.NOTIFY, t.getType());
            assertEquals(8, t.getPriority());
            assertEquals(5, t.getProcessingUnits());
            assertEquals("P-explicit", t.getProducerId());
        }

        @Test
        @DisplayName("100 random tasks all have unique IDs")
        void createRandom_uniqueIds() {
            Set<String> ids = new HashSet<>();
            for (int i = 0; i < 100; i++) {
                assertTrue(ids.add(TaskFactory.createRandom("P").getTaskId()),
                    "Duplicate task ID found");
            }
        }
    }

    // ══════════════════════════════════════════════════════════════════════════
    // TaskType
    // ══════════════════════════════════════════════════════════════════════════

    @Nested
    @DisplayName("TaskType")
    class TaskTypeTests {

        @Test
        @DisplayName("All task types have a non-blank label")
        void allTypes_nonBlankLabel() {
            for (TaskType type : TaskType.values()) {
                assertNotNull(type.getLabel());
                assertFalse(type.getLabel().isBlank(), "Label blank for " + type);
            }
        }

        @Test
        @DisplayName("All task types have positive base processing time")
        void allTypes_positiveBaseProcessingMs() {
            for (TaskType type : TaskType.values()) {
                assertTrue(type.getBaseProcessingMs() > 0,
                    "BaseProcessingMs must be > 0 for " + type);
            }
        }

        @Test
        @DisplayName("IO type has highest base processing time (>= 15ms)")
        void ioType_highBaseProcessing() {
            assertTrue(TaskType.IO.getBaseProcessingMs() >= 15);
        }

        @Test
        @DisplayName("CACHE type has lowest base processing time (<= 5ms)")
        void cacheType_lowBaseProcessing() {
            assertTrue(TaskType.CACHE.getBaseProcessingMs() <= 5);
        }
    }
}
