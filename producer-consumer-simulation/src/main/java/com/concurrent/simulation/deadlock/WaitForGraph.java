package com.concurrent.simulation.deadlock;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Directed Wait-For Graph (WFG) used to detect deadlocks among threads.
 *
 * <h2>Graph Model</h2>
 * <pre>
 *   Nodes  = thread names (String)
 *   Edges  = "thread A is waiting for thread B" (A → B)
 *
 *   An edge A → B means: Thread A holds a resource that Thread B is waiting for,
 *   or equivalently, Thread A is blocked waiting for a resource held by Thread B.
 * </pre>
 *
 * <h2>Deadlock = Cycle in WFG</h2>
 * <p>A cycle in the directed graph indicates a circular dependency → deadlock.
 *
 * <h2>Cycle Detection Algorithm</h2>
 * <p>DFS with three-colour marking (WHITE/GRAY/BLACK – Cormen et al., CLRS Chapter 22):
 * <ul>
 *   <li>WHITE (0): not yet visited</li>
 *   <li>GRAY  (1): currently on the DFS recursion stack (in-progress)</li>
 *   <li>BLACK (2): fully processed (all descendants visited)</li>
 * </ul>
 * <p>A back-edge (encounter a GRAY node) indicates a cycle.
 *
 * <h2>Time Complexity</h2>
 * <ul>
 *   <li>addEdge / removeEdge : O(1) amortised (ConcurrentHashMap)</li>
 *   <li>detectCycle          : O(V + E) where V = threads, E = wait-for relationships</li>
 * </ul>
 *
 * <h2>Thread Safety</h2>
 * <p>{@link ConcurrentHashMap} for the adjacency list; {@code detectCycle} takes a
 * snapshot of keys to avoid {@link ConcurrentModificationException} during DFS.
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public class WaitForGraph {

    private static final Logger log = LoggerFactory.getLogger(WaitForGraph.class);

    // adjacencyList.get(threadA) = set of threads that A is waiting for
    private final ConcurrentHashMap<String, Set<String>> adjacencyList = new ConcurrentHashMap<>();

    // ── Graph mutation ────────────────────────────────────────────────────────

    /**
     * Records that {@code waitingThread} is now waiting for {@code holdingThread}.
     *
     * @param waitingThread thread that is blocked
     * @param holdingThread thread that holds the desired resource
     */
    public void addEdge(String waitingThread, String holdingThread) {
        adjacencyList.computeIfAbsent(waitingThread,
                k -> ConcurrentHashMap.newKeySet()).add(holdingThread);
        // Ensure the holder node exists in the graph even without outgoing edges
        adjacencyList.computeIfAbsent(holdingThread, k -> ConcurrentHashMap.newKeySet());
        log.debug("WFG: edge added {} → {}", waitingThread, holdingThread);
    }

    /**
     * Removes the wait-for edge when the waiting thread successfully acquires the resource.
     *
     * @param waitingThread thread that was blocked
     * @param holdingThread thread that held the resource
     */
    public void removeEdge(String waitingThread, String holdingThread) {
        Set<String> neighbours = adjacencyList.get(waitingThread);
        if (neighbours != null) {
            neighbours.remove(holdingThread);
            if (neighbours.isEmpty()) adjacencyList.remove(waitingThread);
        }
        log.debug("WFG: edge removed {} → {}", waitingThread, holdingThread);
    }

    /**
     * Removes all edges for a thread (e.g. when it terminates or releases all resources).
     *
     * @param thread the thread node to remove
     */
    public void removeNode(String thread) {
        adjacencyList.remove(thread);
        adjacencyList.values().forEach(neighbours -> neighbours.remove(thread));
        log.debug("WFG: node removed {}", thread);
    }

    // ── Cycle detection ───────────────────────────────────────────────────────

    /**
     * Performs a full DFS over the graph to detect any cycle.
     *
     * @return a {@link CycleResult} – either empty (no cycle) or containing
     *         the ordered list of thread names forming the cycle
     *
     * <p>Time complexity: O(V + E)
     */
    public CycleResult detectCycle() {
        // Snapshot the node set to avoid CME during traversal
        Set<String> nodes = new HashSet<>(adjacencyList.keySet());

        // Colour map: 0=WHITE, 1=GRAY, 2=BLACK
        Map<String, Integer> colour = new HashMap<>();
        Map<String, String>  parent = new HashMap<>();
        List<String>         cycle  = new ArrayList<>();

        for (String node : nodes) {
            colour.put(node, 0);  // WHITE
        }

        for (String node : nodes) {
            if (colour.getOrDefault(node, 0) == 0) {  // WHITE
                if (dfs(node, colour, parent, cycle)) {
                    log.warn("WFG: cycle detected! {}", cycle);
                    return new CycleResult(true, cycle);
                }
            }
        }
        return new CycleResult(false, Collections.emptyList());
    }

    /**
     * DFS helper.
     *
     * @param u      current node
     * @param colour colouring map
     * @param parent parent map for path reconstruction
     * @param cycle  output parameter – populated with cycle nodes on detection
     * @return {@code true} if a cycle is found
     */
    private boolean dfs(String u, Map<String, Integer> colour,
                         Map<String, String> parent, List<String> cycle) {
        colour.put(u, 1);  // GRAY – node is on current path

        Set<String> neighbours = adjacencyList.getOrDefault(u, Collections.emptySet());
        for (String v : neighbours) {
            int vColour = colour.getOrDefault(v, 0);
            if (vColour == 1) {
                // Back-edge detected → cycle found; reconstruct path
                reconstructCycle(u, v, parent, cycle);
                return true;
            } else if (vColour == 0) {
                parent.put(v, u);
                if (dfs(v, colour, parent, cycle)) return true;
            }
        }

        colour.put(u, 2);  // BLACK – fully processed
        return false;
    }

    /**
     * Reconstructs the cycle path from the parent map.
     * Traverses from {@code cycleStart} back to {@code cycleEnd} using parent pointers.
     */
    private void reconstructCycle(String cycleEnd, String cycleStart,
                                   Map<String, String> parent, List<String> cycle) {
        cycle.clear();
        cycle.add(cycleStart);
        String current = cycleEnd;
        while (!current.equals(cycleStart) && current != null) {
            cycle.add(0, current);
            current = parent.get(current);
        }
        cycle.add(cycleStart);  // close the cycle
    }

    // ── Inspection ────────────────────────────────────────────────────────────

    /** @return number of nodes (threads) in the graph */
    public int nodeCount() { return adjacencyList.size(); }

    /** @return total directed edges in the graph */
    public int edgeCount() {
        return adjacencyList.values().stream().mapToInt(Set::size).sum();
    }

    /** @return an unmodifiable snapshot of the adjacency list for visualisation */
    public Map<String, Set<String>> getSnapshot() {
        Map<String, Set<String>> snapshot = new HashMap<>();
        adjacencyList.forEach((k, v) -> snapshot.put(k, new HashSet<>(v)));
        return Collections.unmodifiableMap(snapshot);
    }

    /** Clears all nodes and edges. */
    public void clear() { adjacencyList.clear(); }

    // ── Inner result type ─────────────────────────────────────────────────────

    /**
     * Immutable result of a cycle detection run.
     *
     * @param cycleFound whether a cycle was detected
     * @param cyclePath  ordered list of thread names in the cycle (empty if no cycle)
     */
    public record CycleResult(boolean cycleFound, List<String> cyclePath) {

        public CycleResult {
            cyclePath = List.copyOf(cyclePath);
        }

        @Override
        public String toString() {
            return cycleFound ? "CYCLE: " + cyclePath : "NO_CYCLE";
        }
    }
}
