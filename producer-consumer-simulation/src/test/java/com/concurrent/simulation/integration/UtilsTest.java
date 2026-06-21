package com.concurrent.simulation.integration;

import com.concurrent.simulation.utils.ConcurrentCircularBuffer;
import com.concurrent.simulation.utils.SimulationUtils;
import org.junit.jupiter.api.*;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for utility classes: {@link SimulationUtils} and {@link ConcurrentCircularBuffer}.
 *
 * @author Concurrent Simulation Project
 */
@DisplayName("Utility Class Tests")
class UtilsTest {

    // ══════════════════════════════════════════════════════════════════════════
    // SimulationUtils
    // ══════════════════════════════════════════════════════════════════════════

    @Nested
    @DisplayName("SimulationUtils")
    class SimulationUtilsTests {

        @Test
        @DisplayName("sleepQuietly with 0ms returns immediately")
        void sleepQuietly_zeroMs_noSleep() {
            long before = System.nanoTime();
            SimulationUtils.sleepQuietly(0);
            long elapsed = System.nanoTime() - before;
            assertTrue(elapsed < 50_000_000L, "Should return in < 50ms");
        }

        @Test
        @DisplayName("formatNanos: nanoseconds range")
        void formatNanos_nanoRange() {
            assertTrue(SimulationUtils.formatNanos(500).endsWith("ns"));
        }

        @Test
        @DisplayName("formatNanos: microseconds range")
        void formatNanos_microRange() {
            assertTrue(SimulationUtils.formatNanos(5_000).endsWith("µs"));
        }

        @Test
        @DisplayName("formatNanos: milliseconds range")
        void formatNanos_milliRange() {
            assertTrue(SimulationUtils.formatNanos(5_000_000).endsWith("ms"));
        }

        @Test
        @DisplayName("formatNanos: seconds range")
        void formatNanos_secondRange() {
            assertTrue(SimulationUtils.formatNanos(2_000_000_000L).endsWith("s"));
        }

        @Test
        @DisplayName("formatMillis returns HH:mm:ss.SSS format")
        void formatMillis_correctFormat() {
            String result = SimulationUtils.formatMillis(3_661_000L + 500);
            // 3661 seconds = 1h 1m 1s
            assertTrue(result.startsWith("01:01:01"), "Expected '01:01:01...' but got: " + result);
        }

        @Test
        @DisplayName("clamp below min returns min")
        void clamp_belowMin_returnsMin() {
            assertEquals(5, SimulationUtils.clamp(1, 5, 10));
        }

        @Test
        @DisplayName("clamp above max returns max")
        void clamp_aboveMax_returnsMax() {
            assertEquals(10, SimulationUtils.clamp(99, 5, 10));
        }

        @Test
        @DisplayName("clamp in range returns value unchanged")
        void clamp_inRange_unchanged() {
            assertEquals(7, SimulationUtils.clamp(7, 5, 10));
        }

        @Test
        @DisplayName("availableCores returns at least 1")
        void availableCores_atLeastOne() {
            assertTrue(SimulationUtils.availableCores() >= 1);
        }

        @Test
        @DisplayName("optimalThreadCount is greater than core count for IO-heavy")
        void optimalThreadCount_ioHeavy() {
            int cores  = 4;
            int result = SimulationUtils.optimalThreadCount(cores, 10.0);
            assertTrue(result > cores, "IO-heavy optimal count should exceed core count");
        }

        @Test
        @DisplayName("bytesToMB converts correctly")
        void bytesToMB_correct() {
            assertEquals(1.0, SimulationUtils.bytesToMB(1024L * 1024L), 0.001);
        }

        @Test
        @DisplayName("progressBar at 0% shows empty bar")
        void progressBar_zero() {
            String bar = SimulationUtils.progressBar(0, 100, 10);
            assertTrue(bar.contains("0%"));
        }

        @Test
        @DisplayName("progressBar at 100% shows full bar")
        void progressBar_full() {
            String bar = SimulationUtils.progressBar(100, 100, 10);
            assertTrue(bar.contains("100%"));
        }

        @Test
        @DisplayName("formatThroughput: below 1000 shows tasks/s")
        void formatThroughput_low() {
            assertTrue(SimulationUtils.formatThroughput(500.0).contains("tasks/s"));
        }

        @Test
        @DisplayName("formatThroughput: above 1000 shows k tasks/s")
        void formatThroughput_kilo() {
            assertTrue(SimulationUtils.formatThroughput(5_000.0).contains("k tasks/s"));
        }

        @Test
        @DisplayName("formatThroughput: above 1,000,000 shows M tasks/s")
        void formatThroughput_mega() {
            assertTrue(SimulationUtils.formatThroughput(2_000_000.0).contains("M tasks/s"));
        }
    }

    // ══════════════════════════════════════════════════════════════════════════
    // ConcurrentCircularBuffer
    // ══════════════════════════════════════════════════════════════════════════

    @Nested
    @DisplayName("ConcurrentCircularBuffer")
    class CircularBufferTests {

        @Test
        @DisplayName("Capacity is rounded up to next power of two")
        void capacity_roundedUpToPowerOfTwo() {
            ConcurrentCircularBuffer<Integer> buf = new ConcurrentCircularBuffer<>(5);
            assertEquals(8, buf.capacity());   // next power of two >= 5 is 8
        }

        @Test
        @DisplayName("isEmpty on empty buffer returns true")
        void isEmpty_true_whenEmpty() {
            ConcurrentCircularBuffer<String> buf = new ConcurrentCircularBuffer<>(4);
            assertTrue(buf.isEmpty());
            assertEquals(0, buf.size());
        }

        @Test
        @DisplayName("offer and poll FIFO order")
        void offer_poll_fifoOrder() {
            ConcurrentCircularBuffer<Integer> buf = new ConcurrentCircularBuffer<>(4);
            buf.offer(1); buf.offer(2); buf.offer(3);
            assertEquals(1, buf.poll());
            assertEquals(2, buf.poll());
            assertEquals(3, buf.poll());
        }

        @Test
        @DisplayName("poll on empty buffer returns null")
        void poll_emptyBuffer_returnsNull() {
            ConcurrentCircularBuffer<String> buf = new ConcurrentCircularBuffer<>(4);
            assertNull(buf.poll());
        }

        @Test
        @DisplayName("offer on full buffer returns false")
        void offer_fullBuffer_returnsFalse() {
            ConcurrentCircularBuffer<Integer> buf = new ConcurrentCircularBuffer<>(2);
            buf.offer(1); buf.offer(2);
            assertTrue(buf.isFull());
            assertFalse(buf.offer(3));
        }

        @Test
        @DisplayName("offer null throws NullPointerException")
        void offer_null_throws() {
            ConcurrentCircularBuffer<String> buf = new ConcurrentCircularBuffer<>(4);
            assertThrows(NullPointerException.class, () -> buf.offer(null));
        }

        @Test
        @DisplayName("size tracks elements correctly")
        void size_tracksElements() {
            ConcurrentCircularBuffer<String> buf = new ConcurrentCircularBuffer<>(8);
            buf.offer("a"); buf.offer("b");
            assertEquals(2, buf.size());
            buf.poll();
            assertEquals(1, buf.size());
        }

        @Test
        @DisplayName("SPSC: producer thread and consumer thread exchange 1000 items")
        @Timeout(10)
        void spsc_1000items_noLoss() throws InterruptedException {
            ConcurrentCircularBuffer<Integer> buf = new ConcurrentCircularBuffer<>(64);
            int total = 1_000;
            AtomicInteger consumed = new AtomicInteger(0);
            CountDownLatch done    = new CountDownLatch(1);

            Thread producer = new Thread(() -> {
                for (int i = 0; i < total; i++) {
                    while (!buf.offer(i)) Thread.onSpinWait();
                }
            });
            Thread consumer = new Thread(() -> {
                int count = 0;
                while (count < total) {
                    Integer v = buf.poll();
                    if (v != null) { consumed.incrementAndGet(); count++; }
                    else Thread.onSpinWait();
                }
                done.countDown();
            });

            producer.start(); consumer.start();
            assertTrue(done.await(8, java.util.concurrent.TimeUnit.SECONDS));
            producer.join(1_000); consumer.join(1_000);
            assertEquals(total, consumed.get());
        }
    }
}
