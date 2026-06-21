package com.concurrent.simulation.deadlock;

import com.concurrent.simulation.exception.DeadlockException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Scheduled deadlock detector that periodically analyses the {@link WaitForGraph}
 * and invokes a configurable recovery strategy when a cycle is found.
 *
 * <h2>Detection Strategy</h2>
 * <p>Uses a {@link ScheduledExecutorService} to run {@link WaitForGraph#detectCycle()}
 * at a configurable interval. This avoids the overhead of checking on every lock
 * operation while still catching deadlocks quickly (within {@code intervalMs} ms).
 *
 * <h2>Recovery Strategy</h2>
 * <p>On cycle detection the detector:
 * <ol>
 *   <li>Logs the full cycle path.</li>
 *   <li>Records the event for reporting.</li>
 *   <li>Invokes the registered {@link DeadlockRecoveryStrategy} (if any).</li>
 * </ol>
 * Interrupt-based recovery (interrupting one thread in the cycle) is supported
 * via {@link InterruptRecoveryStrategy}.
 *
 * <h2>Time Complexity</h2>
 * <p>Each detection run: O(V + E) for DFS on the wait-for graph.
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public class DeadlockDetector {

    private static final Logger log = LoggerFactory.getLogger(DeadlockDetector.class);

    private final WaitForGraph               waitForGraph;
    private final long                       intervalMs;
    private final DeadlockRecoveryStrategy   recoveryStrategy;
    private final ScheduledExecutorService   scheduler;

    private final AtomicLong               detectionRuns    = new AtomicLong(0);
    private final AtomicLong               deadlocksFound   = new AtomicLong(0);
    private final List<DeadlockEvent>      eventHistory     = new CopyOnWriteArrayList<>();

    private ScheduledFuture<?>             scheduledTask;

    /**
     * Constructs a detector with a custom recovery strategy.
     *
     * @param waitForGraph     the graph to analyse
     * @param intervalMs       how often (ms) to run detection
     * @param recoveryStrategy action to take when a deadlock is found
     */
    public DeadlockDetector(WaitForGraph waitForGraph, long intervalMs,
                             DeadlockRecoveryStrategy recoveryStrategy) {
        this.waitForGraph     = waitForGraph;
        this.intervalMs       = intervalMs;
        this.recoveryStrategy = recoveryStrategy;
        this.scheduler        = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "deadlock-detector");
            t.setDaemon(true);
            return t;
        });
    }

    /** Constructs a detector with a no-op recovery strategy (log only). */
    public DeadlockDetector(WaitForGraph waitForGraph, long intervalMs) {
        this(waitForGraph, intervalMs, cycle -> log.warn("No recovery configured for cycle: {}", cycle));
    }

    // ── Lifecycle ─────────────────────────────────────────────────────────────

    /**
     * Starts the periodic detection schedule.
     * The first run occurs after {@code initialDelayMs} milliseconds.
     *
     * @param initialDelayMs delay before the first detection run
     */
    public void start(long initialDelayMs) {
        scheduledTask = scheduler.scheduleAtFixedRate(
                this::runDetection,
                initialDelayMs,
                intervalMs,
                TimeUnit.MILLISECONDS);
        log.info("DeadlockDetector started: interval={}ms, initialDelay={}ms", intervalMs, initialDelayMs);
    }

    /** Starts with a default 1-second initial delay. */
    public void start() { start(1_000); }

    /**
     * Stops the detector and shuts down the scheduler.
     * Waits up to 5 seconds for the current detection run to complete.
     */
    public void stop() {
        if (scheduledTask != null) scheduledTask.cancel(false);
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
        log.info("DeadlockDetector stopped. Runs={}, DeadlocksFound={}", detectionRuns.get(), deadlocksFound.get());
    }

    // ── Detection ─────────────────────────────────────────────────────────────

    /**
     * Runs a single detection pass. Called by the scheduler.
     */
    private void runDetection() {
        long runId = detectionRuns.incrementAndGet();
        log.debug("Detection run #{} | graph nodes={}, edges={}",
                  runId, waitForGraph.nodeCount(), waitForGraph.edgeCount());

        WaitForGraph.CycleResult result = waitForGraph.detectCycle();

        if (result.cycleFound()) {
            long deadlockId = deadlocksFound.incrementAndGet();
            List<String> cycle = result.cyclePath();
            DeadlockEvent event = new DeadlockEvent(deadlockId, Instant.now(), cycle,
                    waitForGraph.getSnapshot());
            eventHistory.add(event);

            log.error("╔══════════════════════════════════════════╗");
            log.error("║  DEADLOCK DETECTED (ID={}) ║", deadlockId);
            log.error("║  Cycle: {}║", cycle);
            log.error("╚══════════════════════════════════════════╝");

            try {
                recoveryStrategy.recover(cycle);
            } catch (Exception e) {
                log.error("Recovery strategy failed: {}", e.getMessage(), e);
            }
        }
    }

    // ── Metrics ───────────────────────────────────────────────────────────────

    public long getDetectionRuns()  { return detectionRuns.get(); }
    public long getDeadlocksFound() { return deadlocksFound.get(); }
    public List<DeadlockEvent> getEventHistory() { return List.copyOf(eventHistory); }

    // ── Inner types ───────────────────────────────────────────────────────────

    /**
     * Immutable record of a single deadlock event for reporting.
     */
    public static final class DeadlockEvent {
        public final long                     id;
        public final Instant                  detectedAt;
        public final List<String>             cyclePath;
        public final java.util.Map<String, java.util.Set<String>> graphSnapshot;

        public DeadlockEvent(long id, Instant detectedAt, List<String> cyclePath,
                              java.util.Map<String, java.util.Set<String>> graphSnapshot) {
            this.id            = id;
            this.detectedAt    = detectedAt;
            this.cyclePath     = List.copyOf(cyclePath);
            this.graphSnapshot = graphSnapshot;
        }

        @Override
        public String toString() {
            return String.format("DeadlockEvent{id=%d, at=%s, cycle=%s}", id, detectedAt, cyclePath);
        }
    }

    /**
     * Strategy interface for recovering from a detected deadlock.
     * Implementations may interrupt threads, release resources, or log and continue.
     */
    @FunctionalInterface
    public interface DeadlockRecoveryStrategy {
        /**
         * Called when a cycle is detected.
         * @param cyclePath ordered list of thread names in the deadlock cycle
         */
        void recover(List<String> cyclePath);
    }

    /**
     * Recovery strategy that interrupts the first thread in the cycle.
     * This is the simplest form of victim selection (first-in-cycle).
     */
    public static final class InterruptRecoveryStrategy implements DeadlockRecoveryStrategy {
        private static final Logger stratLog = LoggerFactory.getLogger(InterruptRecoveryStrategy.class);

        @Override
        public void recover(List<String> cyclePath) {
            if (cyclePath.isEmpty()) return;
            String victimName = cyclePath.get(0);
            stratLog.warn("Interrupt recovery: selecting victim thread [{}]", victimName);

            Thread.getAllStackTraces().keySet().stream()
                    .filter(t -> t.getName().equals(victimName))
                    .findFirst()
                    .ifPresentOrElse(
                        victim -> {
                            victim.interrupt();
                            stratLog.warn("Interrupted victim thread [{}]", victimName);
                        },
                        () -> stratLog.warn("Victim thread [{}] not found – may have terminated", victimName)
                    );
        }
    }
}
