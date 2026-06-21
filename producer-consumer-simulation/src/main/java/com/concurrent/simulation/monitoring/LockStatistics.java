package com.concurrent.simulation.monitoring;

/**
 * Immutable snapshot of contention metrics for a single named lock.
 *
 * <p>Produced by {@link ContentionMonitor} and consumed by {@link ReportGenerator}.
 *
 * @param lockName         identifier of the monitored lock
 * @param acquisitionCount total successful acquisitions
 * @param totalWaitNs      cumulative wait time in nanoseconds
 * @param avgWaitNs        average wait time per acquisition in nanoseconds
 * @param maxWaitNs        worst-case single acquisition wait in nanoseconds
 * @param contentionCount  number of acquisitions that experienced contention (> 1ms wait)
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public record LockStatistics(
        String lockName,
        long   acquisitionCount,
        long   totalWaitNs,
        long   avgWaitNs,
        long   maxWaitNs,
        long   contentionCount
) {

    /** @return average wait time in milliseconds */
    public double avgWaitMs()  { return avgWaitNs  / 1_000_000.0; }

    /** @return maximum wait time in milliseconds */
    public double maxWaitMs()  { return maxWaitNs  / 1_000_000.0; }

    /** @return total wait time in milliseconds */
    public double totalWaitMs() { return totalWaitNs / 1_000_000.0; }

    /** @return contention rate (0.0 – 1.0) */
    public double contentionRate() {
        return acquisitionCount == 0 ? 0.0 : (double) contentionCount / acquisitionCount;
    }

    @Override
    public String toString() {
        return String.format(
            "LockStatistics{lock='%s', acquisitions=%d, avgWait=%.3fms, maxWait=%.3fms, contentionRate=%.1f%%}",
            lockName, acquisitionCount, avgWaitMs(), maxWaitMs(), contentionRate() * 100);
    }
}
