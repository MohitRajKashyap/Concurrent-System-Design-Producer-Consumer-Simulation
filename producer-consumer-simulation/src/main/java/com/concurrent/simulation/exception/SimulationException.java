package com.concurrent.simulation.exception;

/**
 * Unchecked exception representing unrecoverable simulation errors.
 *
 * <p>Wraps checked exceptions that bubble out of the concurrency layer
 * (e.g. interrupted threads) into a single, well-typed runtime exception
 * for cleaner handling at application boundaries.
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public class SimulationException extends RuntimeException {

    public SimulationException(String message) {
        super(message);
    }

    public SimulationException(String message, Throwable cause) {
        super(message, cause);
    }
}
