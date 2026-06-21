package com.concurrent.simulation.synchronization;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.concurrent.locks.StampedLock;
import java.util.function.Supplier;

/**
 * Generic in-memory cache demonstrating {@link ReentrantReadWriteLock} for
 * concurrent read-heavy access patterns.
 *
 * <h2>Why ReadWriteLock?</h2>
 * <ul>
 *   <li>Multiple readers can hold the read lock simultaneously → high read throughput.</li>
 *   <li>Writers get exclusive access, blocking all readers and other writers.</li>
 *   <li>Ideal for caches, configuration stores, and lookup tables where reads >> writes.</li>
 * </ul>
 *
 * <h2>Read Lock vs Write Lock</h2>
 * <pre>
 *   readLock  → acquired in {@link #get}, {@link #containsKey}, {@link #size}
 *   writeLock → acquired in {@link #put}, {@link #remove}, {@link #clear}
 * </pre>
 *
 * <h2>Complexity</h2>
 * <ul>
 *   <li>get  : O(1) average, concurrent reads allowed</li>
 *   <li>put  : O(1) average, exclusive write access</li>
 * </ul>
 *
 * @param <K> key type
 * @param <V> value type
 *
 * @author Concurrent Simulation Project
 * @version 1.0.0
 */
public class ReadWriteLockCache<K, V> {

    private static final Logger log = LoggerFactory.getLogger(ReadWriteLockCache.class);

    private final Map<K, V>                    store = new HashMap<>();
    private final ReentrantReadWriteLock        rwLock = new ReentrantReadWriteLock(true /* fair */);
    private final ReentrantReadWriteLock.ReadLock  readLock  = rwLock.readLock();
    private final ReentrantReadWriteLock.WriteLock writeLock = rwLock.writeLock();
    private final String                        cacheName;

    public ReadWriteLockCache(String cacheName) {
        this.cacheName = cacheName;
        log.debug("ReadWriteLockCache '{}' created", cacheName);
    }

    // ── Read operations (shared lock) ─────────────────────────────────────────

    /**
     * Retrieves a value by key. Multiple threads may call this concurrently.
     *
     * @param key the lookup key
     * @return an {@link Optional} containing the value, or empty if absent
     */
    public Optional<V> get(K key) {
        readLock.lock();
        try {
            return Optional.ofNullable(store.get(key));
        } finally {
            readLock.unlock();
        }
    }

    /**
     * Returns {@code true} if the cache contains the given key.
     * Acquires the read lock; safe to call concurrently.
     */
    public boolean containsKey(K key) {
        readLock.lock();
        try { return store.containsKey(key); }
        finally { readLock.unlock(); }
    }

    /** Returns the number of cached entries. Read-locked. */
    public int size() {
        readLock.lock();
        try { return store.size(); }
        finally { readLock.unlock(); }
    }

    // ── Write operations (exclusive lock) ────────────────────────────────────

    /**
     * Inserts or updates a key-value pair. Acquires the exclusive write lock.
     *
     * @param key   the key
     * @param value the value (must not be null)
     * @return the previous value, or {@code null} if the key was absent
     */
    public V put(K key, V value) {
        writeLock.lock();
        try {
            V prev = store.put(key, value);
            log.debug("Cache '{}' PUT key={}", cacheName, key);
            return prev;
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * Removes a key from the cache.
     *
     * @param key the key to remove
     * @return the removed value, or {@code null} if absent
     */
    public V remove(K key) {
        writeLock.lock();
        try {
            V removed = store.remove(key);
            log.debug("Cache '{}' REMOVE key={}", cacheName, key);
            return removed;
        } finally {
            writeLock.unlock();
        }
    }

    /** Clears all entries from the cache. Write-locked. */
    public void clear() {
        writeLock.lock();
        try {
            int size = store.size();
            store.clear();
            log.debug("Cache '{}' CLEARED ({} entries removed)", cacheName, size);
        } finally {
            writeLock.unlock();
        }
    }

    /**
     * Compute-if-absent with full write-lock protection.
     * Avoids the TOCTOU (check-then-act) race inherent in a read-then-write pattern.
     *
     * @param key      the key to check
     * @param supplier called only if the key is absent
     * @return existing value, or the newly computed one
     */
    public V computeIfAbsent(K key, Supplier<V> supplier) {
        // First try read lock for the common fast path
        readLock.lock();
        try {
            V existing = store.get(key);
            if (existing != null) return existing;
        } finally {
            readLock.unlock();
        }
        // Key absent: upgrade to write lock
        writeLock.lock();
        try {
            // Re-check under write lock to avoid TOCTOU
            return store.computeIfAbsent(key, k -> supplier.get());
        } finally {
            writeLock.unlock();
        }
    }

    // ── Diagnostics ───────────────────────────────────────────────────────────

    /** @return number of threads waiting to acquire the write lock */
    public int getWriteQueueLength() { return rwLock.getQueueLength(); }

    /** @return number of threads currently holding a read lock */
    public int getReadLockCount()    { return rwLock.getReadLockCount(); }

    public String getCacheName()     { return cacheName; }
}
