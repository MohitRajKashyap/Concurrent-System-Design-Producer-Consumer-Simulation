package com.concurrent.simulation.exception;

import java.util.List;

/**
 * Exception thrown when the deadlock detector identifies a cycle in the wait-for graph.
 *
 * <p>Carries the full cycle path for detailed logging and recovery decisions.
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public class DeadlockException extends SimulationException {

    private final List<String> cyclePath;

    public DeadlockException(String message, List<String> cyclePath) {
        super(message);
        this.cyclePath = List.copyOf(cyclePath);
    }

    /** @return the ordered list of resource IDs forming the deadlock cycle */
    public List<String> getCyclePath() { return cyclePath; }

    @Override
    public String getMessage() {
        return super.getMessage() + " | Cycle: " + cyclePath;
    }
}
