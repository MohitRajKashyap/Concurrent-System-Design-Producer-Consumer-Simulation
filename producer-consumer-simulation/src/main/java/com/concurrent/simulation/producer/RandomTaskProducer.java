package com.concurrent.simulation.producer;

import com.concurrent.simulation.buffer.TaskBuffer;
import com.concurrent.simulation.config.SimulationConfig;
import com.concurrent.simulation.statistics.StatisticsCollector;
import com.concurrent.simulation.task.Task;
import com.concurrent.simulation.task.TaskFactory;

/**
 * Concrete producer that generates random {@link Task}s via {@link TaskFactory}.
 *
 * <p>This is the primary producer used in the default simulation run.
 * It delegates task creation entirely to the factory, keeping concerns separated.
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public class RandomTaskProducer extends AbstractProducer {

    /**
     * Constructs a RandomTaskProducer.
     *
     * @param producerId unique identifier for this producer
     * @param buffer     shared bounded buffer
     * @param config     simulation configuration
     * @param stats      statistics collector
     */
    public RandomTaskProducer(String producerId, TaskBuffer buffer,
                               SimulationConfig config, StatisticsCollector stats) {
        super(producerId, buffer, config, stats);
    }

    /**
     * Delegates to {@link TaskFactory#createRandom(String)} to generate
     * a randomly typed, randomly prioritised task attributed to this producer.
     *
     * @return a new random Task
     */
    @Override
    protected Task produceTask() {
        return TaskFactory.createRandom(producerId);
    }
}
