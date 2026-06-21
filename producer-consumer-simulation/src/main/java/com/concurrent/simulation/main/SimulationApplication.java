package com.concurrent.simulation.main;

import com.concurrent.simulation.config.SimulationConfig;
import com.concurrent.simulation.profiling.BenchmarkRunner;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Application entry point.
 *
 * <h2>Run Modes</h2>
 * <ul>
 *   <li>{@code --benchmark}  : runs full benchmark suite across pool sizes 2/4/8/16/32</li>
 *   <li>{@code --stress}     : runs high-concurrency stress test</li>
 *   <li>{@code (default)}    : runs standard simulation with default config</li>
 * </ul>
 *
 * <h2>Usage</h2>
 * <pre>
 *   mvn exec:java -Dexec.mainClass=com.concurrent.simulation.main.SimulationApplication
 *   mvn exec:java -Dexec.mainClass=... -Dexec.args="--benchmark"
 * </pre>
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public class SimulationApplication {

    private static final Logger log = LoggerFactory.getLogger(SimulationApplication.class);

    public static void main(String[] args) throws InterruptedException {
        log.info("╔══════════════════════════════════════════════════════════════╗");
        log.info("║   Concurrent System Design: Producer-Consumer Simulation     ║");
        log.info("║   Java 17 | Multithreading | Deadlock Detection | Profiling  ║");
        log.info("╚══════════════════════════════════════════════════════════════╝");

        String mode = args.length > 0 ? args[0] : "--default";

        switch (mode) {
            case "--benchmark" -> runBenchmark();
            case "--stress"    -> runStress();
            default            -> runDefault();
        }
    }

    // ── Run modes ─────────────────────────────────────────────────────────────

    private static void runDefault() throws InterruptedException {
        log.info("Mode: DEFAULT simulation");
        SimulationConfig config = SimulationConfig.defaultConfig();
        runSimulation(config);
    }

    private static void runStress() throws InterruptedException {
        log.info("Mode: STRESS TEST");
        SimulationConfig config = SimulationConfig.highConcurrencyConfig();
        runSimulation(config);
    }

    private static void runBenchmark() {
        log.info("Mode: BENCHMARK");
        BenchmarkRunner runner = new BenchmarkRunner("reports");
        var results = runner.run();
        log.info("Benchmark complete. {} configurations tested.", results.size());
    }

    private static void runSimulation(SimulationConfig config) throws InterruptedException {
        SimulationOrchestrator orchestrator = new SimulationOrchestrator(config);
        orchestrator.init();
        orchestrator.start();
        orchestrator.awaitCompletion();
        log.info("Simulation completed successfully.");
    }
}
