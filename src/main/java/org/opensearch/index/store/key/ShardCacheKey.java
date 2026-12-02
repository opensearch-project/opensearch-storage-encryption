/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.index.store.key;

import java.nio.file.Path;
import java.util.Objects;

import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;

/**
 * Immutable composite key for shard-level cache entries.
 * Combines index UUID, shard ID, and index name with optimized hashCode caching.
 * Shared across multiple shard-level registries for consistency.
 * 
 * <p>The index name is stored for convenience (avoiding expensive cluster state lookups)
 * but is NOT part of the key identity - equals/hashCode use the UUID, the shard ID and the scope.
 *
 * <p>The scope is the node-local index directory that holds the index's keyfile (see {@link #scopeOf}),
 * or empty. Keys of resolvers and cached data keys carry it, so the copies of a shard on different nodes
 * are separate entries even when the nodes share a JVM, as in internal-cluster tests, and one node can
 * drop its entries without affecting another's.
 * 
 * <p>This key is used by:
 * <ul>
 * <li>ShardKeyResolverRegistry - for KeyResolver instances</li>
 * <li>EncryptionMetadataCacheRegistry - for EncryptionMetadataCache instances</li>
 * <li>NodeLevelKeyCache - for cached encryption keys</li>
 * </ul>
 * 
 * @opensearch.internal
 */
public final class ShardCacheKey {
    private final String indexUuid;
    private final int shardId;
    private final String indexName;
    private final String scope;
    private int hash; // Lazy-computed cached hashCode

    /**
     * Creates a new shard cache key.
     * 
     * @param indexUuid the index UUID (must not be null)
     * @param shardId the shard ID
     * @param indexName the index name (must not be null)
     */
    public ShardCacheKey(String indexUuid, int shardId, String indexName) {
        this(indexUuid, shardId, indexName, "");
    }

    /**
     * Creates a new shard cache key in {@code scope}, the node-local index directory (see {@link #scopeOf}).
     *
     * @param indexUuid the index UUID (must not be null)
     * @param shardId the shard ID
     * @param indexName the index name (must not be null)
     * @param scope the index directory the key belongs to, or empty (must not be null)
     */
    public ShardCacheKey(String indexUuid, int shardId, String indexName, String scope) {
        this.indexUuid = Objects.requireNonNull(indexUuid, "indexUuid must not be null");
        this.shardId = shardId;
        this.indexName = Objects.requireNonNull(indexName, "indexName must not be null");
        this.scope = Objects.requireNonNull(scope, "scope must not be null");
    }

    /**
     * The scope of keys for an index whose keyfile is in {@code indexDirectory}: its absolute, normalized
     * path, or empty if it isn't a file-system directory.
     *
     * @param indexDirectory the index-level directory holding the keyfile
     * @return the scope
     */
    public static String scopeOf(Directory indexDirectory) {
        return indexDirectory instanceof FSDirectory fsDirectory ? scopeOf(fsDirectory.getDirectory()) : "";
    }

    /**
     * The scope of keys for an index whose keyfile is in the directory {@code indexPath}.
     *
     * @param indexPath the index-level directory holding the keyfile
     * @return its absolute, normalized path
     */
    public static String scopeOf(Path indexPath) {
        return indexPath.toAbsolutePath().normalize().toString();
    }

    /**
     * Gets the index UUID.
     * 
     * @return the index UUID
     */
    public String getIndexUuid() {
        return indexUuid;
    }

    /**
     * Gets the shard ID.
     * 
     * @return the shard ID
     */
    public int getShardId() {
        return shardId;
    }

    /**
     * Gets the index name.
     * 
     * @return the index name
     */
    public String getIndexName() {
        return indexName;
    }

    /**
     * Gets the scope: the node-local index directory this key belongs to, or empty.
     *
     * @return the scope
     */
    public String getScope() {
        return scope;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o)
            return true;
        if (!(o instanceof ShardCacheKey))
            return false;
        ShardCacheKey that = (ShardCacheKey) o;
        // Note: indexName is NOT part of key identity
        return shardId == that.shardId && indexUuid.equals(that.indexUuid) && scope.equals(that.scope);
    }

    @Override
    public int hashCode() {
        int h = hash;
        if (h == 0) {
            // Note: indexName is NOT part of hashCode
            h = Objects.hash(indexUuid, shardId, scope);
            if (h == 0)
                h = 1; // Ensure non-zero for valid empty cache
            hash = h;
        }
        return h;
    }

    @Override
    public String toString() {
        return indexName + "(" + indexUuid + ")-shard-" + shardId + (scope.isEmpty() ? "" : " in " + scope);
    }
}
