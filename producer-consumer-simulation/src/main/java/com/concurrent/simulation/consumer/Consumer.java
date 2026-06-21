package com.concurrent.simulation.consumer;

/**
 * Contract for all consumer actors in the simulation.
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public interface Consumer extends Runnable {

    /** @return a unique identifier for this consumer instance */
    String getConsumerId();

    /** @return total tasks consumed (processed) so far */
    long getTasksConsumed();

    /** Signals the consumer to stop after processing the current task. */
    void shutdown();

    /** @return {@code true} if the consumer has been shut down */
    boolean isShutdown();
}
