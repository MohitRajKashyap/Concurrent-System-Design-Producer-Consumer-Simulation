package com.concurrent.simulation.consumer;

import com.concurrent.simulation.buffer.TaskBuffer;
import com.concurrent.simulation.config.SimulationConfig;
import com.concurrent.simulation.exception.SimulationException;
import com.concurrent.simulation.statistics.StatisticsCollector;
import com.concurrent.simulation.task.Task;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Template-method base class for all {@link Consumer} implementations.
 *
 * <p>Manages the polling loop, graceful shutdown, statistics recording,
 * and error handling. Subclasses implement {@link #processTask(Task)}
 * to define the actual processing logic.
 *
 * <p>The consumer uses a non-blocking {@link TaskBuffer#poll()} with a short
 * sleep to allow clean shutdown when producers have finished.
 *
 * <p>Design Pattern: Template Method (GOF Behavioural).
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public abstract class AbstractConsumer implements Consumer {

    protected final Logger log = LoggerFactory.getLogger(getClass());

    protected final String              consumerId;
    protected final TaskBuffer          buffer;
    protected final SimulationConfig    config;
    protected final StatisticsCollector stats;

    private final AtomicBoolean shutdown       = new AtomicBoolean(false);
    private final AtomicLong    tasksConsumed  = new AtomicLong(0);

    /** Poll interval when buffer appears empty – avoids hot-spinning. */
    private static final long IDLE_SLEEP_MS = 5L;

    protected AbstractConsumer(String consumerId, TaskBuffer buffer,
                                SimulationConfig config, StatisticsCollector stats) {
        this.consumerId = consumerId;
        this.buffer     = buffer;
        this.config     = config;
        this.stats      = stats;
    }

    /**
     * Main consumption loop.
     *
     * <p>Uses non-blocking poll() rather than blocking take() so the shutdown
     * flag is checked frequently, enabling clean termination once producers finish.
     */
    @Override
    public final void run() {
        log.info("Consumer [{}] started on thread {}", consumerId, Thread.currentThread().getName());

        try {
            while (true) {
                Optional<Task> polled = buffer.poll();

                if (polled.isEmpty()) {
                    // No task available right now
                    if (shutdown.get() && buffer.isEmpty()) {
                        break;  // graceful exit: shutdown signalled and buffer drained
                    }
                    Thread.sleep(IDLE_SLEEP_MS);
                    continue;
                }

                Task task = polled.get();
                try {
                    processTask(task);
                    task.markCompleted();
                    long consumed = tasksConsumed.incrementAndGet();
                    stats.recordConsumed(task);
                    log.debug("Consumer [{}] processed task #{}: {}", consumerId, consumed, task);
                } catch (Exception e) {
                    log.error("Consumer [{}] failed to process {}: {}", consumerId, task, e.getMessage(), e);
                    stats.recordError(task, e);
                }

                sleepIfConfigured();
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Consumer [{}] interrupted after consuming {} tasks",
                     consumerId, tasksConsumed.get());
        } catch (Exception e) {
            log.error("Consumer [{}] fatal error: {}", consumerId, e.getMessage(), e);
            throw new SimulationException("Consumer " + consumerId + " failed", e);
        } finally {
            log.info("Consumer [{}] finished. Total consumed: {}", consumerId, tasksConsumed.get());
        }
    }

    /**
     * Hook for concrete subclasses: execute the actual processing of a task.
     *
     * @param task the task to process (never null)
     * @throws Exception any failure during processing (caught and logged by the loop)
     */
    protected abstract void processTask(Task task) throws Exception;

    private void sleepIfConfigured() throws InterruptedException {
        long delay = config.getConsumerDelayMs();
        if (delay > 0) Thread.sleep(delay);
    }

    @Override public String  getConsumerId()    { return consumerId; }
    @Override public long    getTasksConsumed()  { return tasksConsumed.get(); }
    @Override public void    shutdown()          { shutdown.set(true); }
    @Override public boolean isShutdown()        { return shutdown.get(); }
}
