package com.concurrent.simulation.task;

import java.util.concurrent.ThreadLocalRandom;

/**
 * Factory responsible for generating {@link Task} instances with randomised
 * attributes, simulating a real-world heterogeneous workload.
 *
 * <p>Uses {@link ThreadLocalRandom} – the preferred RNG for concurrent code –
 * to avoid contention on a shared {@code Random} instance.
 *
 * <p>Design Pattern: Factory Method (GOF Creational)
 * SOLID: Single Responsibility – task creation only.
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public final class TaskFactory {

    private static final TaskType[] TASK_TYPES      = TaskType.values();
    private static final int        MIN_UNITS        = 1;
    private static final int        MAX_UNITS        = 10;
    private static final int        MIN_PRIORITY     = 1;
    private static final int        MAX_PRIORITY     = 10;
    private static final int        PAYLOAD_MAX_LEN  = 64;

    private TaskFactory() { /* utility class – no instantiation */ }

    /**
     * Creates a random {@link Task} attributed to the given producer.
     *
     * @param producerId identifier of the producing thread
     * @return a fully constructed, unrequeued {@link Task}
     */
    public static Task createRandom(String producerId) {
        ThreadLocalRandom rng = ThreadLocalRandom.current();

        TaskType type            = TASK_TYPES[rng.nextInt(TASK_TYPES.length)];
        int      priority        = rng.nextInt(MIN_PRIORITY, MAX_PRIORITY + 1);
        int      processingUnits = rng.nextInt(MIN_UNITS, MAX_UNITS + 1);
        String   payload         = generatePayload(rng, type);

        return new Task(type, priority, payload, processingUnits, producerId);
    }

    /**
     * Creates a {@link Task} with explicitly specified parameters.
     * Useful for deterministic test scenarios.
     *
     * @param type            task type
     * @param priority        1-10 priority
     * @param processingUnits workload units
     * @param producerId      producer identifier
     * @return constructed task
     */
    public static Task create(TaskType type, int priority, int processingUnits, String producerId) {
        String payload = type.getLabel() + "-payload-" + System.nanoTime();
        return new Task(type, priority, payload, processingUnits, producerId);
    }

    // ── Private helpers ───────────────────────────────────────────────────────

    private static String generatePayload(ThreadLocalRandom rng, TaskType type) {
        int len = rng.nextInt(8, PAYLOAD_MAX_LEN + 1);
        StringBuilder sb = new StringBuilder(type.getLabel()).append(':');
        String chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
        for (int i = 0; i < len; i++) {
            sb.append(chars.charAt(rng.nextInt(chars.length())));
        }
        return sb.toString();
    }
}
