package com.concurrent.simulation.utils;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * General-purpose utility methods for the simulation.
 *
 * <p>All methods are static; this class is not meant to be instantiated.
 * SOLID – Single Responsibility: each method has one clear purpose.
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public final class SimulationUtils {

    private SimulationUtils() { /* utility class */ }

    /**
     * Sleeps for the given duration, converting {@link InterruptedException}
     * into a thread interrupt flag without swallowing it.
     *
     * @param ms milliseconds to sleep (ignored if {@code <= 0})
     */
    public static void sleepQuietly(long ms) {
        if (ms <= 0) return;
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Formats a nanosecond duration into a human-readable string.
     *
     * @param nanos duration in nanoseconds
     * @return e.g. {@code "1.234ms"} or {@code "2.00s"}
     */
    public static String formatNanos(long nanos) {
        if (nanos < 1_000)           return nanos + "ns";
        if (nanos < 1_000_000)       return String.format("%.3fµs", nanos / 1_000.0);
        if (nanos < 1_000_000_000L)  return String.format("%.3fms", nanos / 1_000_000.0);
        return String.format("%.3fs", nanos / 1_000_000_000.0);
    }

    /**
     * Formats a millisecond duration as {@code HH:mm:ss.SSS}.
     *
     * @param ms total milliseconds
     * @return formatted string
     */
    public static String formatMillis(long ms) {
        long hours   = TimeUnit.MILLISECONDS.toHours(ms);
        long minutes = TimeUnit.MILLISECONDS.toMinutes(ms) % 60;
        long seconds = TimeUnit.MILLISECONDS.toSeconds(ms) % 60;
        long millis  = ms % 1_000;
        return String.format("%02d:%02d:%02d.%03d", hours, minutes, seconds, millis);
    }

    /**
     * Returns a {@link Duration} formatted as {@code "Xh Ym Zs Wms"} compactly.
     *
     * @param duration the duration to format
     * @return human-readable representation
     */
    public static String formatDuration(Duration duration) {
        return formatMillis(duration.toMillis());
    }

    /**
     * Clamps a value between a minimum and maximum (inclusive).
     *
     * @param value the input value
     * @param min   minimum allowed value
     * @param max   maximum allowed value
     * @return clamped value
     */
    public static int clamp(int value, int min, int max) {
        return Math.max(min, Math.min(max, value));
    }

    /**
     * Returns the number of available CPU cores, used for sizing thread pools.
     *
     * @return {@link Runtime#availableProcessors()}
     */
    public static int availableCores() {
        return Runtime.getRuntime().availableProcessors();
    }

    /**
     * Computes the optimal thread pool size for a mixed CPU/IO workload
     * using Little's Law: {@code N = cores * (1 + W/C)} where W = wait time,
     * C = compute time.
     *
     * @param cores          number of available CPU cores
     * @param waitTimeFactor ratio of wait/compute time (e.g. 10 for I/O-heavy)
     * @return recommended thread count
     */
    public static int optimalThreadCount(int cores, double waitTimeFactor) {
        return (int) Math.ceil(cores * (1.0 + waitTimeFactor));
    }

    /**
     * Converts bytes to megabytes.
     *
     * @param bytes raw byte count
     * @return megabytes (double)
     */
    public static double bytesToMB(long bytes) {
        return bytes / (1024.0 * 1024.0);
    }

    /**
     * Creates a simple ASCII progress bar.
     *
     * @param current  current progress value
     * @param total    total (100%) value
     * @param width    bar width in characters
     * @return e.g. {@code "[=========>  ] 75%"}
     */
    public static String progressBar(long current, long total, int width) {
        if (total <= 0) return "[" + " ".repeat(width) + "] 0%";
        double pct     = (double) current / total;
        int    filled  = (int) (pct * width);
        int    empty   = width - filled;
        String bar     = "=".repeat(Math.max(0, filled - 1)) + (filled > 0 ? ">" : "") + " ".repeat(empty);
        return String.format("[%-" + width + "s] %3.0f%%", bar, pct * 100);
    }

    /**
     * Formats a throughput value appropriately (tasks/s, k-tasks/s, M-tasks/s).
     *
     * @param throughput tasks per second
     * @return formatted string
     */
    public static String formatThroughput(double throughput) {
        if (throughput >= 1_000_000) return String.format("%.2fM tasks/s", throughput / 1_000_000);
        if (throughput >= 1_000)     return String.format("%.2fk tasks/s", throughput / 1_000);
        return String.format("%.2f tasks/s", throughput);
    }
}
