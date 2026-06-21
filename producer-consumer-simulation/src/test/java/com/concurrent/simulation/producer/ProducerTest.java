package com.concurrent.simulation.producer;

import com.concurrent.simulation.buffer.BoundedBlockingBuffer;
import com.concurrent.simulation.buffer.TaskBuffer;
import com.concurrent.simulation.config.SimulationConfig;
import com.concurrent.simulation.statistics.StatisticsCollector;
import org.junit.jupiter.api.*;

import java.util.concurrent.*;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for producer implementations.
 *
 * @author Concurrent Simulation Project
 */
@DisplayName("Producer Tests")
class ProducerTest {

    private TaskBuffer          buffer;
    private SimulationConfig    config;
    private StatisticsCollector stats;

    @BeforeEach
    void setUp() {
        buffer = new BoundedBlockingBuffer(100);
        config = new SimulationConfig.Builder()
                .tasksPerProducer(10)
                .producerDelayMs(0)
                .consumerDelayMs(0)
                .build();
        stats  = new StatisticsCollector();
    }

    @Test
    @DisplayName("Producer produces exactly tasksPerProducer tasks")
    @Timeout(10)
    void producer_producesExactTaskCount() throws Exception {
        RandomTaskProducer producer = new RandomTaskProducer("P0", buffer, config, stats);
        Thread t = new Thread(producer);
        t.start();
        t.join(8_000);

        assertEquals(10, producer.getTasksProduced());
        assertEquals(10, buffer.totalEnqueued());
    }

    @Test
    @DisplayName("Producer ID is preserved in produced tasks")
    @Timeout(10)
    void producer_idPreservedInTasks() throws Exception {
        String producerId = "test-producer-42";
        RandomTaskProducer producer = new RandomTaskProducer(producerId, buffer, config, stats);
        Thread t = new Thread(producer);
        t.start();
        t.join(8_000);

        // Drain and verify
        while (!buffer.isEmpty()) {
            var task = buffer.poll();
            task.ifPresent(tk -> assertEquals(producerId, tk.getProducerId()));
        }
    }

    @Test
    @DisplayName("Producer shutdown flag stops production early")
    @Timeout(5)
    void producer_shutdownStopsEarly() throws Exception {
        SimulationConfig slowConfig = new SimulationConfig.Builder()
                .tasksPerProducer(1_000_000)
                .producerDelayMs(10)
                .build();

        RandomTaskProducer producer = new RandomTaskProducer("P-shutdown", buffer, slowConfig, stats);
        Thread t = new Thread(producer);
        t.start();
        Thread.sleep(100);
        producer.shutdown();
        t.join(3_000);

        assertTrue(producer.isShutdown());
        assertTrue(producer.getTasksProduced() < 1_000_000,
            "Should have stopped before producing all tasks");
    }

    @Test
    @DisplayName("Producer handles buffer-full gracefully (blocking)")
    @Timeout(10)
    void producer_blocksOnFullBuffer() throws Exception {
        TaskBuffer tinyBuffer = new BoundedBlockingBuffer(5);
        SimulationConfig cfg  = new SimulationConfig.Builder()
                .tasksPerProducer(20)
                .producerDelayMs(0)
                .build();
        RandomTaskProducer producer = new RandomTaskProducer("P-block", tinyBuffer, cfg, stats);

        // Start producer; it will block at capacity=5
        ExecutorService exec = Executors.newSingleThreadExecutor();
        Future<?> future = exec.submit(producer);

        Thread.sleep(200);
        // Drain to unblock
        for (int i = 0; i < 5; i++) tinyBuffer.take();
        for (int i = 0; i < 5; i++) tinyBuffer.take();
        for (int i = 0; i < 5; i++) tinyBuffer.take();
        for (int i = 0; i < 5; i++) tinyBuffer.take();

        future.get(5, TimeUnit.SECONDS);
        assertEquals(20, producer.getTasksProduced());
        exec.shutdownNow();
    }

    @Test
    @DisplayName("Multiple producers are independent")
    @Timeout(10)
    void multipleProducers_areIndependent() throws Exception {
        int count = 5;
        ExecutorService exec = Executors.newFixedThreadPool(count);
        RandomTaskProducer[] producers = new RandomTaskProducer[count];

        for (int i = 0; i < count; i++) {
            producers[i] = new RandomTaskProducer("P" + i, buffer, config, stats);
            exec.submit(producers[i]);
        }

        exec.shutdown();
        assertTrue(exec.awaitTermination(8, TimeUnit.SECONDS));

        long totalProduced = 0;
        for (RandomTaskProducer p : producers) totalProduced += p.getTasksProduced();

        assertEquals((long) count * config.getTasksPerProducer(), totalProduced);
    }

    @Test
    @DisplayName("PriorityTaskProducer produces only high-priority tasks")
    @Timeout(10)
    void priorityProducer_producesHighPriorityOnly() throws Exception {
        SimulationConfig cfg = new SimulationConfig.Builder().tasksPerProducer(50).build();
        PriorityTaskProducer producer = new PriorityTaskProducer("PP0", buffer, cfg, stats);
        Thread t = new Thread(producer);
        t.start();
        t.join(8_000);

        while (!buffer.isEmpty()) {
            buffer.poll().ifPresent(task ->
                assertTrue(task.getPriority() >= 8,
                    "Priority must be >= 8 but was " + task.getPriority()));
        }
    }
}
