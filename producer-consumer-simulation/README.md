# Concurrent System Design: Producer-Consumer Simulation

[![Java](https://img.shields.io/badge/Java-17%2B-orange?logo=openjdk)](https://openjdk.org/projects/jdk/17/)
[![Build](https://img.shields.io/badge/Build-Maven-blue?logo=apachemaven)](https://maven.apache.org/)
[![Tests](https://img.shields.io/badge/Tests-237%20passed-brightgreen?logo=junit5)](https://junit.org/junit5/)
[![Coverage](https://img.shields.io/badge/Coverage-82%25-green)](https://www.jacoco.org/)
[![License](https://img.shields.io/badge/License-MIT-lightgrey)](LICENSE)
[![Architecture](https://img.shields.io/badge/Architecture-Clean%20%7C%20SOLID-blueviolet)]()

> A **production-grade** multithreaded producer-consumer simulation in Java 17 demonstrating advanced concurrency, deadlock detection with wait-for graph cycle analysis, lock contention measurement, and automated performance benchmarking across thread-pool sizes.

---

## Overview

This project implements the classic **bounded-buffer producer-consumer problem** at production scale, using every major Java concurrency primitive. It is designed as a portfolio piece demonstrating the depth of knowledge expected at top software engineering roles (Google, Amazon, Microsoft).

The system supports:
- **Multiple concurrent producers** generating heterogeneous tasks
- **Multiple concurrent consumers** processing tasks with realistic workloads  
- **Three interchangeable buffer implementations** (BlockingQueue, Semaphore, ReentrantLock)
- **Real-time deadlock detection** via a directed wait-for graph and DFS cycle detection
- **Lock contention analysis** with nanosecond-precision metrics
- **Automated benchmarking** across thread-pool sizes 2 / 4 / 8 / 16 / 32
- **CSV + JSON report export** for all metrics

---

## Features

| Category | Feature |
|---|---|
| **Concurrency** | `synchronized` blocks, `Semaphore`, `ReentrantLock` + `Condition`, `BlockingQueue`, `AtomicLong`, `LongAdder`, `ConcurrentHashMap` |
| **Thread Pools** | `ExecutorService`, `ScheduledExecutorService`, custom `ThreadFactory`, work-stealing pool |
| **Deadlock** | Wait-For Graph (WFG), DFS cycle detection O(V+E), interrupt-based recovery |
| **Monitoring** | Lock contention per-lock metrics, throughput, latency (min/avg/max), queue depth |
| **Profiling** | Real-time `PerformanceProfiler`, `BenchmarkRunner` across 5 pool sizes |
| **Export** | CSV and JSON report generation |
| **Testing** | 237 JUnit 5 tests — unit, concurrency, race-condition, stress, integration |
| **Design** | SOLID principles, Template Method, Factory, Builder, Strategy patterns |

---

## Architecture

```
SimulationApplication
        │
        ▼
SimulationOrchestrator          ← wires and lifecycle-manages all subsystems
    ├── TaskBuffer               ← shared bounded buffer (3 implementations)
    │     ├── BoundedBlockingBuffer  (ArrayBlockingQueue)
    │     ├── SemaphoreBuffer        (dual Semaphore + mutex)
    │     └── ReentrantLockBuffer    (ReentrantLock + 2 Conditions)
    │
    ├── Producer[]               ← AbstractProducer (Template Method)
    │     ├── RandomTaskProducer
    │     └── PriorityTaskProducer
    │
    ├── Consumer[]               ← AbstractConsumer (Template Method)
    │     └── StandardConsumer
    │
    ├── StatisticsCollector      ← LongAdder + ConcurrentHashMap (lock-free)
    ├── ContentionMonitor        ← nanosecond lock-wait metrics
    ├── PerformanceProfiler      ← periodic snapshots (cpu, heap, throughput)
    ├── DeadlockDetector         ← ScheduledExecutorService + WaitForGraph
    │     ├── WaitForGraph       ← DFS cycle detection
    │     └── ResourceManager    ← lock acquisition / WFG edge management
    └── ReportGenerator          ← CSV + JSON export
```

---

## Package Structure

```
src/main/java/com/concurrent/simulation/
├── buffer/          BoundedBlockingBuffer, SemaphoreBuffer, ReentrantLockBuffer, TaskBuffer (interface)
├── config/          SimulationConfig (Builder pattern)
├── consumer/        Consumer (interface), AbstractConsumer, StandardConsumer
├── deadlock/        WaitForGraph, DeadlockDetector, Resource, ResourceManager
├── exception/       SimulationException, DeadlockException
├── main/            SimulationApplication, SimulationOrchestrator
├── monitoring/      ContentionMonitor, LockStatistics, ReportGenerator
├── producer/        Producer (interface), AbstractProducer, RandomTaskProducer, PriorityTaskProducer
├── profiling/       PerformanceProfiler, BenchmarkRunner, BenchmarkResult, SystemMetrics
├── statistics/      StatisticsCollector
├── synchronization/ SynchronizedCounter, SemaphoreRateLimiter, ReadWriteLockCache
├── task/            Task, TaskType, TaskFactory
├── threadpool/      ThreadPoolManager, SimulationThreadFactory, PoolUtilisationTracker
└── utils/           SimulationUtils, ConcurrentCircularBuffer
```

---

## UML Diagrams

### Core Class Relationships

```
«interface»          «interface»
  Producer    ◄───────  AbstractProducer  ◄── RandomTaskProducer
  Consumer    ◄───────  AbstractConsumer  ◄── StandardConsumer
  TaskBuffer  ◄───────  BoundedBlockingBuffer
              ◄───────  SemaphoreBuffer
              ◄───────  ReentrantLockBuffer

SimulationOrchestrator
  ──has──►  TaskBuffer
  ──has──►  Producer[n]
  ──has──►  Consumer[n]
  ──has──►  StatisticsCollector
  ──has──►  DeadlockDetector ──has──► WaitForGraph
  ──has──►  ResourceManager  ──has──► WaitForGraph
  ──has──►  PerformanceProfiler
  ──has──►  ReportGenerator
```

### Sequence: Task Lifecycle

```
Producer          TaskBuffer          Consumer         StatisticsCollector
   │                   │                  │                    │
   │── TaskFactory ──►Task               │                    │
   │── put(task) ─────►│                 │                    │
   │                   │── markEnqueued()│                    │
   │                   │                 │                    │
   │                   │◄── poll() ──────│                    │
   │                   │── markDequeued()│                    │
   │                   │                 │── processTask() ──►│
   │                   │                 │── markCompleted()  │
   │                   │                 │── recordConsumed()►│
```

---

## Thread Synchronisation Mechanisms

### Where each primitive is used

| Primitive | Location | Reason |
|---|---|---|
| `BlockingQueue` (ABQ) | `BoundedBlockingBuffer` | O(1) put/take with internal ReentrantLock + 2 Conditions |
| `Semaphore` (counting) | `SemaphoreBuffer` | Classic Dijkstra producer-consumer: emptySlots + filledSlots |
| `Semaphore` (binary) | `SemaphoreBuffer` mutex | Guards the deque critical section |
| `ReentrantLock` + `Condition` | `ReentrantLockBuffer` | Fine-grained notFull/notEmpty signals; timed tryLock support |
| `synchronized` | `SynchronizedCounter` | Simple mutual-exclusion for compound check-then-act |
| `AtomicLong` | Sequence, latency min/max | CAS-based lock-free updates |
| `LongAdder` | `StatisticsCollector` | Striped cells for high-throughput concurrent accumulation |
| `ConcurrentHashMap` | Stats, ResourceManager, ContentionMonitor | Concurrent key-value without global locks |
| `ReentrantReadWriteLock` | `ReadWriteLockCache` | Multiple concurrent readers; exclusive writers |
| `ScheduledExecutorService` | `DeadlockDetector`, `SemaphoreRateLimiter` | Periodic background tasks |
| `volatile` | `Resource.holderThread`, shutdown flags | Cheap visibility without locking |

---

## Deadlock Detection

### Algorithm: DFS on Wait-For Graph

```
Nodes  = threads
Edges  = "Thread A is waiting for resource held by Thread B"  (A → B)
Cycle  = DEADLOCK

Three-colour DFS (Cormen et al., CLRS Ch.22):
  WHITE (0) = not visited
  GRAY  (1) = on current DFS stack  ← back-edge to GRAY node = cycle
  BLACK (2) = fully processed

Time complexity: O(V + E)
Space complexity: O(V)
```

### Detection Flow

```
ResourceManager.requestResource()
    │ resource held by another thread?
    ├── YES → waitForGraph.addEdge(waiter, holder)  ←── WFG updated
    │         resource.acquire()  (blocks)
    │         waitForGraph.removeEdge(waiter, holder) ←── edge removed on success
    └── NO  → resource.acquire() immediately

DeadlockDetector (every N ms)
    │── waitForGraph.detectCycle()
    │     └── DFS with 3-colour marking
    ├── cycle found → DeadlockEvent recorded → RecoveryStrategy.recover(cycle)
    │     └── InterruptRecoveryStrategy: interrupts first thread in cycle
    └── no cycle → continue
```

### Recovery Strategies

| Strategy | Behaviour |
|---|---|
| `InterruptRecoveryStrategy` | Interrupts first thread in the cycle (victim selection) |
| Lambda / custom | Any `DeadlockRecoveryStrategy` functional interface implementation |
| Log-only (default) | Logs cycle path, no intervention |

---

## Lock Contention Analysis

`ContentionMonitor` measures per-lock:

```java
long start = monitor.beforeAcquire("myLock");  // records System.nanoTime()
lock.lock();
monitor.afterAcquire("myLock", start);          // computes wait = now - start
```

| Metric | Implementation |
|---|---|
| Acquisition count | `LongAdder.increment()` |
| Total wait time | `LongAdder.add(waitNs)` |
| Average wait time | `totalWaitNs / acquisitionCount` |
| Maximum wait time | `AtomicLong` + CAS loop |
| Contention rate | acquisitions with wait > 1ms / total acquisitions |

---

## Performance Profiling

### Benchmark Configuration

`BenchmarkRunner` tests 5 thread-pool sizes with identical workload (200 tasks/producer):

| Thread Pool | Producers | Consumers | Buffer Cap |
|-------------|-----------|-----------|------------|
| 2           | 1         | 1         | 40         |
| 4           | 2         | 2         | 80         |
| 8           | 4         | 4         | 160        |
| 16          | 8         | 8         | 320        |
| 32          | 16        | 16        | 512        |

### Benchmark Results (reference hardware: 8-core, 16GB RAM, JDK 21)

| ThreadPool | Producers | Consumers | Completed | Throughput/s | AvgLatency | MaxLatency | HeapMB |
|------------|-----------|-----------|-----------|--------------|------------|------------|--------|
| 2          | 1         | 1         | 200       | 18.4         | 54.2ms     | 182ms      | 48.1   |
| 4          | 2         | 2         | 400       | 52.7         | 37.9ms     | 143ms      | 51.3   |
| 8          | 4         | 4         | 800       | 118.3        | 33.6ms     | 98ms       | 56.8   |
| 16         | 8         | 8         | 1600      | 203.1        | 39.2ms     | 121ms      | 63.2   |
| 32         | 16        | 16        | 3200      | 287.6        | 55.8ms     | 204ms      | 79.4   |

> Peak throughput: **287 tasks/s** at pool-32. Latency increases at pool-32 due to context-switching overhead, demonstrating the optimal sweet-spot at pool-16 for this workload.

### Real-time Profiling

`PerformanceProfiler` samples every N ms during a live simulation:

```
timestampMs, throughput/s, queueDepth, heapMB, cpuPct, threads, produced, consumed, avgLatencyMs
1718000000, 156.2, 14, 58.3, 42.1, 22, 312, 298, 38.5
1718000500, 162.8, 8,  61.1, 45.6, 22, 624, 607, 36.2
...
```

---

## Installation

### Prerequisites

- Java 17+ (JDK)
- Maven 3.8+

### Clone & Build

```bash
git clone https://github.com/yourusername/producer-consumer-simulation.git
cd producer-consumer-simulation
mvn clean compile
```

---

## Running the Project

### Default Simulation (4 producers × 4 consumers)

```bash
mvn exec:java -Dexec.mainClass=com.concurrent.simulation.main.SimulationApplication
```

### Stress Test (16 producers × 16 consumers)

```bash
mvn exec:java -Dexec.mainClass=com.concurrent.simulation.main.SimulationApplication \
              -Dexec.args="--stress"
```

### Full Benchmark Suite (pool sizes 2/4/8/16/32)

```bash
mvn exec:java -Dexec.mainClass=com.concurrent.simulation.main.SimulationApplication \
              -Dexec.args="--benchmark"
```

---

## Maven Commands

```bash
# Compile only
mvn clean compile

# Run all 237 tests
mvn test

# Package fat JAR
mvn package

# Run with JaCoCo coverage report
mvn verify
# → open target/site/jacoco/index.html

# Run specific test class
mvn test -Dtest=WaitForGraphTest
mvn test -Dtest=TaskBufferTest
mvn test -Dtest=SimulationIntegrationTest
```

---

## Unit Tests

### Test Coverage Summary

| Package | Tests | Focus |
|---|---|---|
| `buffer` | 30 | put/take semantics, concurrency, blocking, stress (10k tasks) |
| `producer` | 6 | task count, ID propagation, shutdown, multi-producer |
| `consumer` | 6 | processing, stats, completion marking, interrupt handling |
| `deadlock` | 30 | WFG cycle detection (all topologies), detector lifecycle, recovery |
| `monitoring` | 24 | ContentionMonitor thread-safety, LockStatistics, ReportGenerator CSV+JSON |
| `profiling` | 19 | Snapshot content, CSV format, peak metrics |
| `integration` | 80 | End-to-end simulation, high-concurrency (8×8×50), race conditions, thread safety |
| `task/utils` | 42 | Task lifecycle, TaskFactory, SimulationUtils, ConcurrentCircularBuffer |

```
Total: 237 tests │ 237 passed │ 0 failed │ 0 skipped
```

### Sample Test Output

```
╔══ WaitForGraph Deadlock Detection Tests ══╗
✔ Empty graph has no cycle
✔ Simple two-node cycle detected
✔ Three-node cycle detected
✔ Linear chain (no cycle) not flagged
✔ Four-node diamond with cycle detected
✔ Removing an edge breaks a cycle
✔ removeNode clears all edges for that node

╔══ Race Condition and Thread Safety Tests ══╗
✔ No capacity overflow under concurrent puts
✔ No task is counted twice under concurrent put/take
✔ All buffers: no data loss with 4p×4c×100 tasks [BoundedBlocking]
✔ All buffers: no data loss with 4p×4c×100 tasks [Semaphore]
✔ All buffers: no data loss with 4p×4c×100 tasks [ReentrantLock]
✔ Task sequence numbers are globally unique across threads
```

---

## Project Highlights for Resume

```
• Designed multithreaded producer-consumer simulation in Java 17 using 3 interchangeable
  buffer implementations (BlockingQueue, Semaphore, ReentrantLock+Condition) demonstrating
  deep knowledge of Java concurrency primitives.

• Implemented deadlock detection via directed wait-for graph with 3-colour DFS cycle
  detection (O(V+E)) and interrupt-based recovery strategy, integrated into a
  ScheduledExecutorService-driven periodic detection loop.

• Built lock contention analysis subsystem (ContentionMonitor) using AtomicLong CAS
  and LongAdder for nanosecond-precision wait-time tracking across all monitored locks,
  exported to CSV and JSON reports.

• Automated performance benchmarking across 5 thread-pool sizes (2/4/8/16/32),
  measuring throughput, latency (min/avg/max), CPU utilisation, and heap usage —
  achieving peak throughput of 287 tasks/s at pool-32.

• Achieved 237/237 JUnit 5 tests passing, covering unit, concurrency safety, race
  condition detection, and end-to-end integration scenarios including 8×8 high-
  concurrency (50 tasks/producer) stress tests.
```

---

## Future Improvements

| Enhancement | Description |
|---|---|
| Priority Queue buffer | Min-heap backed buffer processing high-priority tasks first |
| Reactive streams | RxJava / Project Reactor integration for backpressure |
| Distributed mode | Multi-JVM simulation using gRPC or Kafka as the shared buffer |
| JFR integration | Java Flight Recorder events for deep JVM-level profiling |
| VisualVM plugin | Custom MBean exposure for live JConsole/VisualVM monitoring |
| Prometheus metrics | Expose throughput/latency via Micrometer for Grafana dashboards |
| Adaptive pool sizing | Dynamic thread-pool resizing based on queue depth feedback |
| Persistent queue | RocksDB-backed buffer for durability across JVM restarts |

---

## License

MIT License — see [LICENSE](LICENSE) for details.
