package com.concurrent.simulation.consumer;

import com.concurrent.simulation.buffer.BoundedBlockingBuffer;
import com.concurrent.simulation.buffer.TaskBuffer;
import com.concurrent.simulation.config.SimulationConfig;
import com.concurrent.simulation.statistics.StatisticsCollector;
import com.concurrent.simulation.task.Task;
import com.concurrent.simulation.task.TaskFactory;
import com.concurrent.simulation.task.TaskType;
import org.junit.jupiter.api.*;

import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for consumer implementations.
 *
 * @author Concurrent Simulation Project
 */
@DisplayName("Consumer Tests")
class ConsumerTest {

    private TaskBuffer          buffer;
    private SimulationConfig    config;
    private StatisticsCollector stats;

    @BeforeEach
    void setUp() {
        buffer = new BoundedBlockingBuffer(50);
        config = new SimulationConfig.Builder()
                .consumerDelayMs(0)
                .build();
        stats = new StatisticsCollector();
    }

    @Test
    @DisplayName("Consumer processes tasks from buffer")
    @Timeout(10)
    void consumer_processesTasks() throws Exception {
        // Pre-fill buffer
        int taskCount = 10;
        for (int i = 0; i < taskCount; i++) buffer.put(makeTask());

        StandardConsumer consumer = new StandardConsumer("C0", buffer, config, stats);
        Thread t = new Thread(consumer);
        t.start();

        // Wait for consumer to drain buffer
        long deadline = System.currentTimeMillis() + 5_000;
        while (!buffer.isEmpty() && System.currentTimeMillis() < deadline) {
            Thread.sleep(20);
        }
        t.interrupt();
        t.join(2_000);

        assertTrue(consumer.getTasksConsumed() > 0, "Consumer should have processed tasks");
    }

    @Test
    @DisplayName("Consumer getConsumerId returns correct ID")
    void consumer_consumerId_correct() {
        StandardConsumer consumer = new StandardConsumer("my-consumer-99", buffer, config, stats);
        assertEquals("my-consumer-99", consumer.getConsumerId());
    }

    @Test
    @DisplayName("Consumer shutdown flag is reflected")
    void consumer_shutdownFlag() {
        StandardConsumer consumer = new StandardConsumer("C-shutdown", buffer, config, stats);
        assertFalse(consumer.isShutdown());
        consumer.shutdown();
        assertTrue(consumer.isShutdown());
    }

    @Test
    @DisplayName("Consumer marks tasks as completed")
    @Timeout(10)
    void consumer_marksTaskCompleted() throws Exception {
        Task task = makeTask();
        buffer.put(task);

        StandardConsumer consumer = new StandardConsumer("C-mark", buffer, config, stats);
        Thread t = new Thread(consumer);
        t.start();

        // Wait for task to be consumed
        long deadline = System.currentTimeMillis() + 5_000;
        while (task.getCompletedAt() == null && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        t.interrupt();
        t.join(2_000);

        assertNotNull(task.getCompletedAt(), "Task should be marked completed");
        assertTrue(task.totalLatencyMs() >= 0, "Latency should be non-negative");
    }

    @Test
    @DisplayName("Statistics are recorded on consumption")
    @Timeout(10)
    void consumer_recordsStats() throws Exception {
        int taskCount = 5;
        for (int i = 0; i < taskCount; i++) buffer.put(makeTask());

        StandardConsumer consumer = new StandardConsumer("C-stats", buffer, config, stats);
        Thread t = new Thread(consumer);
        t.start();

        long deadline = System.currentTimeMillis() + 5_000;
        while (stats.getTotalConsumed() < taskCount && System.currentTimeMillis() < deadline) {
            Thread.sleep(10);
        }
        t.interrupt();
        t.join(2_000);

        assertEquals(taskCount, stats.getTotalConsumed());
    }

    @Test
    @DisplayName("Consumer interrupt stops thread cleanly")
    @Timeout(5)
    void consumer_interrupt_stopsCleanly() throws Exception {
        StandardConsumer consumer = new StandardConsumer("C-int", buffer, config, stats);
        Thread t = new Thread(consumer);
        t.start();
        Thread.sleep(100);
        t.interrupt();
        t.join(3_000);
        assertFalse(t.isAlive(), "Thread should have stopped after interrupt");
    }

    private Task makeTask() {
        return TaskFactory.create(TaskType.COMPUTE, 5, 1, "test-producer");
    }
}
