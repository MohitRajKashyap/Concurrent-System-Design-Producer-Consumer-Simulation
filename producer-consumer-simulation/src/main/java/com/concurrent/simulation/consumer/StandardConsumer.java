package com.concurrent.simulation.consumer;

import com.concurrent.simulation.buffer.TaskBuffer;
import com.concurrent.simulation.config.SimulationConfig;
import com.concurrent.simulation.statistics.StatisticsCollector;
import com.concurrent.simulation.task.Task;

/**
 * Standard consumer that simulates processing by sleeping proportional
 * to the task's type-base-cost and processing units.
 *
 * <p>Processing delay = {@code task.getType().getBaseProcessingMs() * task.getProcessingUnits()}
 * This models realistic heterogeneous workloads without burning actual CPU.
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public class StandardConsumer extends AbstractConsumer {

    public StandardConsumer(String consumerId, TaskBuffer buffer,
                             SimulationConfig config, StatisticsCollector stats) {
        super(consumerId, buffer, config, stats);
    }

    /**
     * Simulates task processing via a proportional sleep.
     * In a real system this would be a database write, HTTP call, computation, etc.
     *
     * @param task the task to process
     * @throws InterruptedException if sleep is interrupted
     */
    @Override
    protected void processTask(Task task) throws InterruptedException {
        long processingMs = (long) task.getType().getBaseProcessingMs() * task.getProcessingUnits();
        log.debug("Consumer [{}] processing {} | estimated {}ms",
                  consumerId, task.getTaskId(), processingMs);
        if (processingMs > 0) Thread.sleep(processingMs);
    }
}
