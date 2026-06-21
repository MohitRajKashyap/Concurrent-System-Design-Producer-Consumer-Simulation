package com.concurrent.simulation.producer;

import com.concurrent.simulation.buffer.TaskBuffer;
import com.concurrent.simulation.config.SimulationConfig;
import com.concurrent.simulation.statistics.StatisticsCollector;
import com.concurrent.simulation.task.Task;
import com.concurrent.simulation.task.TaskFactory;
import com.concurrent.simulation.task.TaskType;

import java.util.concurrent.ThreadLocalRandom;

/**
 * Concrete producer that generates exclusively high-priority tasks (priority 8–10).
 *
 * <p>Demonstrates the extensibility of the producer hierarchy: new production
 * strategies only require overriding {@link #produceTask()}.
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public class PriorityTaskProducer extends AbstractProducer {

    private static final int MIN_HIGH_PRIORITY = 8;
    private static final int MAX_HIGH_PRIORITY = 10;

    public PriorityTaskProducer(String producerId, TaskBuffer buffer,
                                 SimulationConfig config, StatisticsCollector stats) {
        super(producerId, buffer, config, stats);
    }

    @Override
    protected Task produceTask() {
        ThreadLocalRandom rng  = ThreadLocalRandom.current();
        TaskType          type = TaskType.values()[rng.nextInt(TaskType.values().length)];
        int priority = rng.nextInt(MIN_HIGH_PRIORITY, MAX_HIGH_PRIORITY + 1);
        return TaskFactory.create(type, priority, rng.nextInt(1, 6), producerId);
    }
}
