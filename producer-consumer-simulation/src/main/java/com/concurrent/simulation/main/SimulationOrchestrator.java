package com.concurrent.simulation.main;

import com.concurrent.simulation.buffer.BoundedBlockingBuffer;
import com.concurrent.simulation.buffer.TaskBuffer;
import com.concurrent.simulation.config.SimulationConfig;
import com.concurrent.simulation.consumer.StandardConsumer;
import com.concurrent.simulation.deadlock.DeadlockDetector;
import com.concurrent.simulation.deadlock.ResourceManager;
import com.concurrent.simulation.deadlock.WaitForGraph;
import com.concurrent.simulation.monitoring.ContentionMonitor;
import com.concurrent.simulation.monitoring.ReportGenerator;
import com.concurrent.simulation.producer.RandomTaskProducer;
import com.concurrent.simulation.statistics.StatisticsCollector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;

/**
 * Orchestrates the full producer-consumer simulation lifecycle.
 *
 * <h2>Responsibilities</h2>
 * <ol>
 *   <li>Wire all subsystems (buffer, producers, consumers, deadlock detector, monitor).</li>
 *   <li>Submit producers and consumers to an {@link ExecutorService} thread pool.</li>
 *   <li>Run for the configured duration, then perform graceful shutdown.</li>
 *   <li>Export reports on completion.</li>
 * </ol>
 *
 * <h2>Graceful Shutdown Sequence</h2>
 * <pre>
 *   1. Signal all producers to stop via shutdown().
 *   2. Allow consumers to drain the buffer.
 *   3. Interrupt all remaining threads.
 *   4. Stop the deadlock detector.
 *   5. Export CSV and JSON reports.
 * </pre>
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public class SimulationOrchestrator {

    private static final Logger log = LoggerFactory.getLogger(SimulationOrchestrator.class);

    private final SimulationConfig    config;
    private final StatisticsCollector stats;
    private final ContentionMonitor   contentionMonitor;

    // ── Subsystems ────────────────────────────────────────────────────────────
    private TaskBuffer        buffer;
    private ExecutorService   executor;
    private DeadlockDetector  deadlockDetector;
    private ResourceManager   resourceManager;
    private WaitForGraph      waitForGraph;
    private ReportGenerator   reportGenerator;

    private final List<com.concurrent.simulation.producer.Producer> producers = new ArrayList<>();
    private final List<com.concurrent.simulation.consumer.Consumer> consumers = new ArrayList<>();

    public SimulationOrchestrator(SimulationConfig config) {
        this.config           = config;
        this.stats            = new StatisticsCollector();
        this.contentionMonitor = new ContentionMonitor();
    }

    // ── Lifecycle ─────────────────────────────────────────────────────────────

    /**
     * Initialises all subsystems.
     * Must be called before {@link #start()}.
     */
    public void init() {
        log.info("Initialising simulation: {}", config);

        // Buffer
        buffer = new BoundedBlockingBuffer(config.getBufferCapacity());

        // Thread pool
        executor = Executors.newFixedThreadPool(
            config.getThreadPoolSize(),
            new SimulationThreadFactory("sim-worker"));

        // Deadlock detection
        waitForGraph    = new WaitForGraph();
        resourceManager = new ResourceManager(waitForGraph);
        if (config.isDeadlockDetectionEnabled()) {
            deadlockDetector = new DeadlockDetector(
                waitForGraph,
                config.getDeadlockDetectionIntervalMs(),
                new DeadlockDetector.InterruptRecoveryStrategy());
        }

        // Producers
        for (int i = 0; i < config.getProducerCount(); i++) {
            producers.add(new RandomTaskProducer("producer-" + i, buffer, config, stats));
        }

        // Consumers
        for (int i = 0; i < config.getConsumerCount(); i++) {
            consumers.add(new StandardConsumer("consumer-" + i, buffer, config, stats));
        }

        // Reporting
        reportGenerator = new ReportGenerator(stats, contentionMonitor, config.getReportOutputDir());

        log.info("Simulation initialised: {} producers, {} consumers, buffer capacity={}",
                 config.getProducerCount(), config.getConsumerCount(), config.getBufferCapacity());
    }

    /**
     * Starts the simulation:
     * submits all producers and consumers to the thread pool,
     * and starts the deadlock detector.
     */
    public void start() {
        log.info("Starting simulation…");

        if (config.isDeadlockDetectionEnabled() && deadlockDetector != null) {
            deadlockDetector.start();
        }

        consumers.forEach(executor::submit);
        producers.forEach(executor::submit);

        log.info("Simulation running. Duration: {}ms", config.getSimulationDurationMs());
    }

    /**
     * Blocks until the simulation completes (all producers finish),
     * then gracefully shuts everything down and exports reports.
     *
     * @throws InterruptedException if the calling thread is interrupted while waiting
     */
    public void awaitCompletion() throws InterruptedException {
        executor.shutdown();  // no more new submissions; existing tasks continue

        long timeoutMs = config.getSimulationDurationMs() + 30_000; // extra grace period
        // Wait a little for producers to finish (they have a fixed task count)
        // then signal consumers to drain and exit
        long producerTimeoutMs = (long) config.getTasksPerProducer()
                * config.getProducerCount() * 200L + 10_000;
        boolean producersDone = executor.awaitTermination(
                Math.min(producerTimeoutMs, timeoutMs), TimeUnit.MILLISECONDS);

        if (!producersDone) {
            log.warn("Producers did not finish within timeout; signalling shutdown");
        }

        // Signal all consumers to stop after draining remaining tasks
        consumers.forEach(com.concurrent.simulation.consumer.Consumer::shutdown);

        // Give consumers time to drain the buffer
        boolean completed = executor.awaitTermination(30, TimeUnit.SECONDS);
        if (!completed) {
            log.warn("Consumers did not drain within 30s; forcing shutdown");
            executor.shutdownNow();
        }

        stop();
    }

    /** Stops all subsystems and exports reports. */
    public void stop() {
        log.info("Stopping simulation…");

        producers.forEach(com.concurrent.simulation.producer.Producer::shutdown);

        if (deadlockDetector != null) deadlockDetector.stop();

        log.info("Simulation statistics: {}", stats.summary());

        if (config.isProfilingEnabled()) {
            exportReports();
        }
    }

    // ── Accessors ─────────────────────────────────────────────────────────────

    public StatisticsCollector  getStats()             { return stats; }
    public ContentionMonitor    getContentionMonitor() { return contentionMonitor; }
    public TaskBuffer           getBuffer()            { return buffer; }
    public DeadlockDetector     getDeadlockDetector()  { return deadlockDetector; }
    public ResourceManager      getResourceManager()   { return resourceManager; }

    // ── Private ───────────────────────────────────────────────────────────────

    private void exportReports() {
        try {
            var csv  = reportGenerator.writeCsvReport();
            var json = reportGenerator.writeJsonReport();
            log.info("Reports exported: CSV={}, JSON={}", csv, json);
        } catch (IOException e) {
            log.error("Failed to export reports: {}", e.getMessage(), e);
        }
    }

    // ── Inner thread factory ──────────────────────────────────────────────────

    private static final class SimulationThreadFactory implements ThreadFactory {
        private final String       prefix;
        private final ThreadGroup  group = new ThreadGroup("simulation");
        private int                count = 0;

        SimulationThreadFactory(String prefix) { this.prefix = prefix; }

        @Override
        public Thread newThread(Runnable r) {
            Thread t = new Thread(group, r, prefix + "-" + count++);
            t.setDaemon(false);
            t.setPriority(Thread.NORM_PRIORITY);
            return t;
        }
    }
}
