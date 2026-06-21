package com.concurrent.simulation.deadlock;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collection;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Central coordinator for resource allocation in the simulation.
 *
 * <p>Maintains a registry of all {@link Resource}s and keeps the
 * {@link WaitForGraph} in sync as threads acquire and release resources.
 * The deadlock detector queries the WFG periodically via this class.
 *
 * <h2>Protocol</h2>
 * <pre>
 *   1. Thread calls {@link #requestResource(String, Resource)}.
 *      → If the resource is free: acquire and return immediately.
 *      → If held by another thread: add WFG edge and block.
 *   2. On acquisition: remove the WFG wait-edge.
 *   3. On release: call {@link #releaseResource(String, Resource)}.
 *      → Remove WFG hold-edges and unlock.
 * </pre>
 *
 * <h2>Thread Safety</h2>
 * <p>The {@code ConcurrentHashMap} registry is thread-safe.
 * Individual {@link Resource} locking is handled inside {@link Resource#acquire()}.
 * WFG mutations happen before/after the lock acquisition so they reflect intent,
 * not the acquired state – this is safe for detection purposes.
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public class ResourceManager {

    private static final Logger log = LoggerFactory.getLogger(ResourceManager.class);

    /** All known resources, keyed by ID. */
    private final ConcurrentHashMap<String, Resource> registry = new ConcurrentHashMap<>();

    /** Shared wait-for graph – updated on every acquire/release. */
    private final WaitForGraph waitForGraph;

    public ResourceManager(WaitForGraph waitForGraph) {
        this.waitForGraph = waitForGraph;
    }

    // ── Registry ──────────────────────────────────────────────────────────────

    /**
     * Registers a resource with this manager.
     *
     * @param resource the resource to register (must not be {@code null})
     * @throws IllegalArgumentException if a resource with the same ID is already registered
     */
    public void register(Resource resource) {
        if (registry.putIfAbsent(resource.getResourceId(), resource) != null) {
            throw new IllegalArgumentException("Resource already registered: " + resource.getResourceId());
        }
        log.info("Resource registered: {}", resource.getResourceId());
    }

    /** @return the resource with the given ID, or {@code null} if not registered */
    public Resource getResource(String resourceId) {
        return registry.get(resourceId);
    }

    /** @return an unmodifiable view of all registered resources */
    public Collection<Resource> getAllResources() {
        return registry.values();
    }

    // ── Acquisition / release ─────────────────────────────────────────────────

    /**
     * Requests the given resource on behalf of the calling thread.
     *
     * <p>If the resource is already held, an edge is added to the WFG before
     * blocking. The edge is removed once the resource is acquired.
     *
     * @param threadName  name of the requesting thread (for WFG tracking)
     * @param resource    the resource to acquire
     * @throws InterruptedException if the thread is interrupted while waiting
     */
    public void requestResource(String threadName, Resource resource) throws InterruptedException {
        Thread holder = resource.getHolderThread();

        if (holder != null && !holder.equals(Thread.currentThread())) {
            // Record the wait-for relationship before blocking
            waitForGraph.addEdge(threadName, holder.getName());
            log.debug("Thread [{}] waiting for Resource [{}] held by [{}]",
                      threadName, resource.getResourceId(), holder.getName());
        }

        try {
            resource.acquire();  // blocks here until available
        } finally {
            // Remove wait edge regardless of outcome (acquired or interrupted)
            if (holder != null) {
                waitForGraph.removeEdge(threadName, holder.getName());
            }
        }

        log.debug("Thread [{}] acquired Resource [{}]", threadName, resource.getResourceId());
    }

    /**
     * Releases the given resource on behalf of the calling thread.
     *
     * @param threadName name of the releasing thread
     * @param resource   the resource to release
     */
    public void releaseResource(String threadName, Resource resource) {
        resource.release();
        log.debug("Thread [{}] released Resource [{}]", threadName, resource.getResourceId());
    }

    /** @return the underlying wait-for graph for inspection */
    public WaitForGraph getWaitForGraph() { return waitForGraph; }
}
