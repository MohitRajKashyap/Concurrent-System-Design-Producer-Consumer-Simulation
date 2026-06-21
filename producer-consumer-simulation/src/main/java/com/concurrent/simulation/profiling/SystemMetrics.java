package com.concurrent.simulation.profiling;

import com.sun.management.OperatingSystemMXBean;

import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;

/**
 * Utility for sampling JVM and OS-level performance metrics.
 *
 * <p>Uses {@link OperatingSystemMXBean} (com.sun extension) for CPU load
 * and {@link MemoryMXBean} for heap usage.
 *
 * <p>Note: {@link OperatingSystemMXBean} is a Sun/Oracle extension available
 * in HotSpot JVMs. On other JVMs a fallback of -1 is returned for CPU metrics.
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public final class SystemMetrics {

    private static final OperatingSystemMXBean OS_BEAN;
    private static final MemoryMXBean          MEM_BEAN = ManagementFactory.getMemoryMXBean();

    static {
        java.lang.management.OperatingSystemMXBean rawBean =
                ManagementFactory.getOperatingSystemMXBean();
        OS_BEAN = (rawBean instanceof OperatingSystemMXBean osMBean) ? osMBean : null;
    }

    private SystemMetrics() { /* utility */ }

    /**
     * @return JVM process CPU load as a fraction [0.0, 1.0], or -1 if unavailable
     */
    public static double getProcessCpuLoad() {
        return OS_BEAN != null ? OS_BEAN.getProcessCpuLoad() : -1.0;
    }

    /**
     * @return system-wide CPU load as a fraction [0.0, 1.0], or -1 if unavailable
     */
    public static double getSystemCpuLoad() {
        return OS_BEAN != null ? OS_BEAN.getCpuLoad() : -1.0;
    }

    /**
     * @return heap memory used by the JVM in bytes
     */
    public static long getHeapUsedBytes() {
        return MEM_BEAN.getHeapMemoryUsage().getUsed();
    }

    /**
     * @return heap memory used in megabytes
     */
    public static double getHeapUsedMB() {
        return getHeapUsedBytes() / (1024.0 * 1024.0);
    }

    /**
     * @return maximum heap memory available to the JVM in megabytes
     */
    public static double getHeapMaxMB() {
        return MEM_BEAN.getHeapMemoryUsage().getMax() / (1024.0 * 1024.0);
    }

    /**
     * @return number of live threads in the JVM
     */
    public static int getLiveThreadCount() {
        return ManagementFactory.getThreadMXBean().getThreadCount();
    }

    /**
     * @return available processor count
     */
    public static int getAvailableProcessors() {
        return Runtime.getRuntime().availableProcessors();
    }

    /**
     * Returns a summary string suitable for logging.
     */
    public static String summary() {
        return String.format(
            "SystemMetrics{cpu=%.1f%%, heapUsed=%.1fMB, threads=%d}",
            getProcessCpuLoad() * 100, getHeapUsedMB(), getLiveThreadCount());
    }
}
