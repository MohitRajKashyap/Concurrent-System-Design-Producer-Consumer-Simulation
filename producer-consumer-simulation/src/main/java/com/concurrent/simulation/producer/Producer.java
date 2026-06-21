package com.concurrent.simulation.producer;

/**
 * Contract for all producer actors in the simulation.
 *
 * <p>A producer is a {@link Runnable} that generates {@link com.concurrent.simulation.task.Task}s
 * and places them onto a shared {@link com.concurrent.simulation.buffer.TaskBuffer}.
 *
 * <p>SOLID – Interface Segregation: only the production behaviour is declared here.
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public interface Producer extends Runnable {

    /** @return a unique identifier for this producer instance */
    String getProducerId();

    /** @return total tasks produced so far */
    long getTasksProduced();

    /** Signals the producer to finish after its current task and stop. */
    void shutdown();

    /** @return {@code true} if the producer has been shut down */
    boolean isShutdown();
}
