package com.concurrent.simulation.producer;

import com.concurrent.simulation.buffer.TaskBuffer;
import com.concurrent.simulation.config.SimulationConfig;
import com.concurrent.simulation.exception.SimulationException;
import com.concurrent.simulation.statistics.StatisticsCollector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Template-method base class for all {@link Producer} implementations.
 *
 * <p>Encapsulates common lifecycle, shutdown signalling, delay handling,
 * and statistics reporting so concrete subclasses only override
 * {@link #produceTask()} – the "what" of production.
 *
 * <p>Design Pattern: Template Method (GOF Behavioural).
 * SOLID: Open/Closed – extend without modifying; Liskov – all subclasses honour the contract.
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public abstract class AbstractProducer implements Producer {

    protected final Logger log = LoggerFactory.getLogger(getClass());

    protected final String             producerId;
    protected final TaskBuffer         buffer;
    protected final SimulationConfig   config;
    protected final StatisticsCollector stats;

    private final AtomicBoolean shutdown      = new AtomicBoolean(false);
    private final AtomicLong    tasksProduced = new AtomicLong(0);

    protected AbstractProducer(String producerId, TaskBuffer buffer,
                                SimulationConfig config, StatisticsCollector stats) {
        this.producerId = producerId;
        this.buffer     = buffer;
        this.config     = config;
        this.stats      = stats;
    }

    /**
     * Main production loop – template method pattern.
     * <ol>
     *   <li>Repeat up to {@code tasksPerProducer} times (or until shutdown).</li>
     *   <li>Create a task via {@link #produceTask()} (hook – implemented by subclass).</li>
     *   <li>Put the task on the shared buffer (blocking if full).</li>
     *   <li>Record statistics.</li>
     *   <li>Sleep for the configured inter-production delay.</li>
     * </ol>
     */
    @Override
    public final void run() {
        log.info("Producer [{}] started on thread {}", producerId, Thread.currentThread().getName());
        int taskLimit = config.getTasksPerProducer();

        try {
            for (int i = 0; i < taskLimit && !shutdown.get(); i++) {
                var task = produceTask();
                buffer.put(task);
                long produced = tasksProduced.incrementAndGet();
                stats.recordProduced(task);
                log.debug("Producer [{}] produced task #{}: {}", producerId, produced, task);

                sleepIfConfigured();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Producer [{}] interrupted after producing {} tasks", producerId, tasksProduced.get());
        } catch (Exception e) {
            log.error("Producer [{}] encountered fatal error: {}", producerId, e.getMessage(), e);
            throw new SimulationException("Producer " + producerId + " failed", e);
        } finally {
            shutdown.set(true);
            log.info("Producer [{}] finished. Total produced: {}", producerId, tasksProduced.get());
        }
    }

    /**
     * Hook method to be implemented by subclasses.
     * Creates and returns a single task ready to be buffered.
     *
     * @return a fully constructed {@link com.concurrent.simulation.task.Task}
     */
    protected abstract com.concurrent.simulation.task.Task produceTask();

    private void sleepIfConfigured() throws InterruptedException {
        long delay = config.getProducerDelayMs();
        if (delay > 0) Thread.sleep(delay);
    }

    @Override public String  getProducerId()   { return producerId; }
    @Override public long    getTasksProduced() { return tasksProduced.get(); }
    @Override public void    shutdown()         { shutdown.set(true); }
    @Override public boolean isShutdown()       { return shutdown.get(); }
}
