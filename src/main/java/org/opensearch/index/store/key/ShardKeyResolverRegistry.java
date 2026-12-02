/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.index.store.key;

import java.nio.file.Path;
import java.security.Provider;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.store.Directory;
import org.opensearch.common.crypto.MasterKeyProvider;

/**
 * Registry that ensures only one KeyResolver instance exists per shard.
 * This prevents race conditions when multiple components try to create resolvers
 * for the same shard simultaneously.
 * 
 * <p>Uses shard-level granularity (indexUuid + shardId) for precise lifecycle management
 * and cache isolation between shards. Each entry is also scoped to the node-local index directory
 * holding the keyfile ({@link ShardCacheKey#scopeOf}), so nodes sharing a JVM, as in internal-cluster
 * tests, have separate resolvers, and a node that no longer holds an index can drop its own with
 * {@link #removeResolvers(Path)}.
 * 
 * <p>Index-level locking ensures that when multiple shards of the same index are created
 * concurrently, only one thread initializes the shared index-level keyfile.
 *
 * @opensearch.internal
 */
public class ShardKeyResolverRegistry {

    /**
     * Private constructor to prevent instantiation of utility class.
     */
    private ShardKeyResolverRegistry() {}

    private static final Logger logger = LogManager.getLogger(ShardKeyResolverRegistry.class);

    // Thread-safe cache of resolvers by shard
    private static final ConcurrentMap<ShardCacheKey, KeyResolver> resolverCache = new ConcurrentHashMap<>();

    // Index-level locks for keyfile initialization
    // Ensures that concurrent creation of multiple shards from the same index
    // doesn't result in race conditions when initializing the shared keyfile
    private static final ConcurrentMap<String, Object> indexInitLocks = new ConcurrentHashMap<>();

    /**
     * Gets or creates a KeyResolver for the specified shard.
     * If a resolver already exists for this shard, returns the existing instance.
     * Otherwise, creates a new resolver and caches it.
     * 
     * <p>This method is thread-safe and prevents race conditions during resolver creation.
     * Uses index-level locking to ensure that when multiple shards of the same index
     * are created concurrently, only one thread initializes the shared keyfile.
     *
     * @param indexUuid      the unique identifier for the index
     * @param indexDirectory the directory where encryption keys are stored
     * @param provider       the JCE provider for cryptographic operations
     * @param keyProvider    the master key provider
     * @param shardId        the shard ID
     * @return the KeyResolver instance for this shard
     * @throws RuntimeException if resolver creation fails
     */
    public static KeyResolver getOrCreateResolver(
        String indexUuid,
        Directory indexDirectory,
        Provider provider,
        MasterKeyProvider keyProvider,
        int shardId,
        String indexName
    ) {
        ShardCacheKey key = new ShardCacheKey(indexUuid, shardId, indexName, ShardCacheKey.scopeOf(indexDirectory));

        // Get or create index-level lock object for this index
        // This ensures all shards of the same index synchronize on the same lock
        Object indexLock = indexInitLocks.computeIfAbsent(indexUuid, k -> new Object());

        // Synchronize at INDEX level to serialize keyfile initialization
        // This prevents race conditions when multiple shards are created concurrently
        synchronized (indexLock) {
            return resolverCache.computeIfAbsent(key, k -> {
                try {
                    return new DefaultKeyResolver(indexUuid, indexName, indexDirectory, provider, keyProvider, shardId);
                } catch (KeyCacheException e) {
                    // KeyCacheException already has clean, actionable error message - just rethrow
                    throw e;
                } catch (Exception e) {
                    // Unexpected error - wrap with context
                    throw new RuntimeException("Failed to create KeyResolver for shard: " + k, e);
                }
            });
        }
    }

    /**
     * Gets the cached resolver for the specified shard, in any scope. On a node with its own JVM there is
     * at most one; when nodes share a JVM, this returns any one of theirs.
     *
     * @param indexUuid the unique identifier for the index
     * @param shardId   the shard ID
     * @param indexName the index name
     * @return the KeyResolver instance for this shard, or null if none exists
     */
    public static KeyResolver getResolver(String indexUuid, int shardId, String indexName) {
        for (Map.Entry<ShardCacheKey, KeyResolver> entry : resolverCache.entrySet()) {
            if (entry.getKey().getShardId() == shardId && entry.getKey().getIndexUuid().equals(indexUuid)) {
                return entry.getValue();
            }
        }
        return null;
    }

    /**
     * Gets the key, scope included, under which a resolver for the specified shard is registered, in any
     * scope (see {@link #getResolver(String, int, String)}).
     *
     * @param indexUuid the unique identifier for the index
     * @param shardId   the shard ID
     * @return the registered key, or null if none exists
     */
    public static ShardCacheKey getKey(String indexUuid, int shardId) {
        for (ShardCacheKey key : resolverCache.keySet()) {
            if (key.getShardId() == shardId && key.getIndexUuid().equals(indexUuid)) {
                return key;
            }
        }
        return null;
    }

    /**
     * Gets the cached resolver registered under {@code key}, scope included.
     *
     * @param key the shard's key
     * @return the KeyResolver instance, or null if none exists
     */
    public static KeyResolver getResolver(ShardCacheKey key) {
        return resolverCache.get(key);
    }

    /**
     * Removes the cached resolvers for the specified shard, in every scope (on every node sharing this
     * JVM), and evicts their keys from the node-level cache. To remove one node's entries, use
     * {@link #removeResolvers(Path)}.
     * Cleans up the index-level lock if this was the last shard for the index.
     *
     * @param indexUuid the unique identifier for the index
     * @param shardId   the shard ID
     * @param indexName the index name
     * @return the removed resolver, or null if no resolver was cached for this shard
     */
    public static KeyResolver removeResolver(String indexUuid, int shardId, String indexName) {
        KeyResolver removed = null;
        for (ShardCacheKey key : List.copyOf(resolverCache.keySet())) {
            if (key.getShardId() == shardId && key.getIndexUuid().equals(indexUuid)) {
                KeyResolver resolver = removeResolver(key);
                if (resolver != null) {
                    removed = resolver;
                }
            }
        }
        return removed;
    }

    /**
     * Removes the resolver registered under {@code key} and evicts its key from the node-level cache.
     *
     * @param key the shard's key, scope included
     * @return the removed resolver, or null if none was registered
     */
    public static KeyResolver removeResolver(ShardCacheKey key) {
        KeyResolver removed = resolverCache.remove(key);
        if (removed != null) {
            // Evict from node-level cache when shard is removed
            try {
                NodeLevelKeyCache.getInstance().evict(key);
            } catch (IllegalStateException e) {
                logger.debug("Could not evict from NodeLevelKeyCache: {}", e.getMessage());
            }

            // Clean up index lock if no more shards remain for this index
            // This prevents memory leaks from accumulating lock objects
            String indexUuid = key.getIndexUuid();
            synchronized (indexInitLocks) {
                boolean hasOtherShards = resolverCache.keySet().stream().anyMatch(k -> k.getIndexUuid().equals(indexUuid));
                if (!hasOtherShards) {
                    indexInitLocks.remove(indexUuid);
                }
            }
        }
        return removed;
    }

    /**
     * Removes every resolver whose keyfile is in the index directory {@code indexPath}, and evicts their
     * keys: the entries of one node for one index. Called when the index leaves the node, so that a shard
     * of it allocated to the node later gets a new resolver, which reads or writes the keyfile in the
     * directory that shard uses.
     *
     * @param indexPath the node-local index directory
     * @return the number of resolvers removed
     */
    public static int removeResolvers(Path indexPath) {
        String scope = ShardCacheKey.scopeOf(indexPath);
        List<ShardCacheKey> keys = new ArrayList<>();
        for (ShardCacheKey key : resolverCache.keySet()) {
            if (key.getScope().equals(scope)) {
                keys.add(key);
            }
        }
        int removed = 0;
        for (ShardCacheKey key : keys) {
            if (removeResolver(key) != null) {
                removed++;
            }
        }
        return removed;
    }

    /**
     * Gets the number of cached resolvers.
     * Useful for monitoring and testing.
     *
     * @return the number of cached KeyResolver instances
     */
    public static int getCacheSize() {
        return resolverCache.size();
    }

    /**
     * Clears all cached resolvers and index-level locks.
     * This method is primarily for testing purposes.
     *
     * @return the number of resolvers that were removed
     */
    public static int clearCache() {
        int size = resolverCache.size();
        resolverCache.clear();
        indexInitLocks.clear();
        return size;
    }

    /**
     * Checks if a resolver is cached for the specified shard.
     *
     * @param indexUuid the unique identifier for the index
     * @param shardId   the shard ID
     * @param indexName the index name
     * @return true if a resolver is cached for this shard, false otherwise
     */
    public static boolean hasResolver(String indexUuid, int shardId, String indexName) {
        return getResolver(indexUuid, shardId, indexName) != null;
    }

    /**
     * Gets any resolver for the specified index UUID that exists on this node.
     * Since all shards of an index share the same master key (stored at index level),
     * any shard's resolver can be used to check key availability.
     * 
     * This is useful for operations that need a resolver but don't know which
     * specific shards exist locally (e.g., health checks, key availability checks).
     * 
     * @param indexUuid the unique identifier for the index
     * @return any KeyResolver for this index, or null if no shards exist on this node
     */
    public static KeyResolver getAnyResolverForIndex(String indexUuid) {
        for (Map.Entry<ShardCacheKey, KeyResolver> entry : resolverCache.entrySet()) {
            if (entry.getKey().getIndexUuid().equals(indexUuid)) {
                return entry.getValue();  // Return first match - all shards share same master key
            }
        }
        return null;  // No shards for this index on this node
    }

    /**
     * Gets any shard ID for the specified index UUID that exists on this node.
     * Since all shards of an index share the same master key, any shard ID can be used
     * for cache lookups.
     * 
     * @param indexUuid the unique identifier for the index
     * @return any shard ID for this index, or -1 if no shards exist on this node
     */
    public static int getAnyShardIdForIndex(String indexUuid) {
        ShardCacheKey key = getAnyKeyForIndex(indexUuid);
        return key == null ? -1 : key.getShardId();
    }

    /**
     * Gets the key, scope included, of any resolver registered for the specified index on this node.
     *
     * @param indexUuid the unique identifier for the index
     * @return any registered key for this index, or null if no shards exist on this node
     */
    public static ShardCacheKey getAnyKeyForIndex(String indexUuid) {
        for (ShardCacheKey key : resolverCache.keySet()) {
            if (key.getIndexUuid().equals(indexUuid)) {
                return key;  // Return first match - all shards share same master key
            }
        }
        return null;  // No shards for this index on this node
    }

    /**
     * Gets all unique index UUIDs that have encrypted shards on this node.
     * This deduplicates the shard-level entries to return index-level UUIDs.
     * 
     * <p>This is the definitive list of encrypted indices on this node because:
     * <ul>
     *   <li>Only encrypted indices have resolvers</li>
     *   <li>Only shards on this node get registered</li>
     *   <li>The registry is the single source of truth</li>
     * </ul>
     * 
     * <p>Useful for proactive health checks and monitoring operations that need to
     * iterate over all encrypted indices present on this node.
     * 
     * @return a set of all unique index UUIDs with cached resolvers on this node
     */
    public static Set<String> getAllIndexUuids() {
        Set<String> indexUuids = new HashSet<>();
        for (ShardCacheKey key : resolverCache.keySet()) {
            indexUuids.add(key.getIndexUuid());
        }
        return indexUuids;
    }
}
