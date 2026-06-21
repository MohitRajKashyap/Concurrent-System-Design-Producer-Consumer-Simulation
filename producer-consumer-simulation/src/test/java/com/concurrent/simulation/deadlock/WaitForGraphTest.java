package com.concurrent.simulation.deadlock;

import org.junit.jupiter.api.*;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Unit tests for {@link WaitForGraph} cycle detection.
 *
 * @author Concurrent Simulation Project
 */
@DisplayName("WaitForGraph Deadlock Detection Tests")
class WaitForGraphTest {

    private WaitForGraph graph;

    @BeforeEach
    void setUp() { graph = new WaitForGraph(); }

    @Test
    @DisplayName("Empty graph has no cycle")
    void emptyGraph_noCycle() {
        WaitForGraph.CycleResult result = graph.detectCycle();
        assertFalse(result.cycleFound());
        assertTrue(result.cyclePath().isEmpty());
    }

    @Test
    @DisplayName("Single node no cycle")
    void singleNode_noCycle() {
        graph.addEdge("A", "B");
        graph.removeEdge("A", "B");
        assertFalse(graph.detectCycle().cycleFound());
    }

    @Test
    @DisplayName("Simple two-node cycle detected")
    void twoNodeCycle_detected() {
        // A → B → A
        graph.addEdge("A", "B");
        graph.addEdge("B", "A");
        WaitForGraph.CycleResult result = graph.detectCycle();
        assertTrue(result.cycleFound());
        assertFalse(result.cyclePath().isEmpty());
    }

    @Test
    @DisplayName("Three-node cycle detected")
    void threeNodeCycle_detected() {
        // A → B → C → A
        graph.addEdge("A", "B");
        graph.addEdge("B", "C");
        graph.addEdge("C", "A");
        assertTrue(graph.detectCycle().cycleFound());
    }

    @Test
    @DisplayName("Linear chain (no cycle) not flagged")
    void linearChain_noCycle() {
        // A → B → C → D (no back edge)
        graph.addEdge("A", "B");
        graph.addEdge("B", "C");
        graph.addEdge("C", "D");
        assertFalse(graph.detectCycle().cycleFound());
    }

    @Test
    @DisplayName("Removing an edge breaks a cycle")
    void removeEdge_breaksCycle() {
        graph.addEdge("A", "B");
        graph.addEdge("B", "A");
        assertTrue(graph.detectCycle().cycleFound());

        graph.removeEdge("B", "A");
        assertFalse(graph.detectCycle().cycleFound());
    }

    @Test
    @DisplayName("removeNode clears all edges for that node")
    void removeNode_clearsEdges() {
        graph.addEdge("A", "B");
        graph.addEdge("B", "C");
        graph.addEdge("C", "A");
        assertTrue(graph.detectCycle().cycleFound());

        graph.removeNode("C");
        assertFalse(graph.detectCycle().cycleFound());
    }

    @Test
    @DisplayName("nodeCount and edgeCount are accurate")
    void nodeAndEdgeCount() {
        graph.addEdge("A", "B");
        graph.addEdge("B", "C");
        assertEquals(3, graph.nodeCount());
        assertEquals(2, graph.edgeCount());
    }

    @Test
    @DisplayName("clear removes all nodes and edges")
    void clear_removesAll() {
        graph.addEdge("A", "B");
        graph.addEdge("B", "A");
        graph.clear();
        assertEquals(0, graph.nodeCount());
        assertEquals(0, graph.edgeCount());
        assertFalse(graph.detectCycle().cycleFound());
    }

    @Test
    @DisplayName("Snapshot returns immutable copy of adjacency list")
    void getSnapshot_isImmutable() {
        graph.addEdge("X", "Y");
        var snapshot = graph.getSnapshot();
        assertThrows(UnsupportedOperationException.class, () -> snapshot.put("Z", null));
    }

    @Test
    @DisplayName("Four-node diamond with cycle detected")
    void diamondWithCycle_detected() {
        // A → B, A → C, B → D, C → D, D → A  (cycle: A→B→D→A or A→C→D→A)
        graph.addEdge("A", "B");
        graph.addEdge("A", "C");
        graph.addEdge("B", "D");
        graph.addEdge("C", "D");
        graph.addEdge("D", "A");
        assertTrue(graph.detectCycle().cycleFound());
    }

    @Test
    @DisplayName("Diamond without cycle not flagged")
    void diamondWithoutCycle_noCycle() {
        // A → B, A → C, B → D, C → D  (no back edges)
        graph.addEdge("A", "B");
        graph.addEdge("A", "C");
        graph.addEdge("B", "D");
        graph.addEdge("C", "D");
        assertFalse(graph.detectCycle().cycleFound());
    }
}
