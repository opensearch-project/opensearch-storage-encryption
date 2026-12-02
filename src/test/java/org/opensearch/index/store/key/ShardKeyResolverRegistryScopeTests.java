/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.index.store.key;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.Key;
import java.security.Provider;
import java.security.Security;
import java.util.Arrays;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.util.IOUtils;
import org.junit.After;
import org.junit.Before;
import org.opensearch.action.support.clustermanager.AcknowledgedResponse;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.action.ActionFuture;
import org.opensearch.common.crypto.DataKeyPair;
import org.opensearch.common.crypto.MasterKeyProvider;
import org.opensearch.common.settings.Settings;
import org.opensearch.index.store.metrics.CryptoMetricsService;
import org.opensearch.telemetry.metrics.MetricsRegistry;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.transport.client.AdminClient;
import org.opensearch.transport.client.Client;
import org.opensearch.transport.client.IndicesAdminClient;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

/**
 * Resolvers and cached keys are scoped to a node's index directory: copies of a shard on nodes that share a
 * JVM have separate entries, and when an index leaves a node, removing that node's entries leaves the
 * others alone and makes the next shard of the index on the node start from its keyfile.
 */
@ThreadLeakFilters(filters = org.opensearch.index.store.CaffeineThreadLeakFilter.class)
public class ShardKeyResolverRegistryScopeTests extends OpenSearchTestCase {

    private static final String UUID = "scope-index-uuid";
    private static final String NAME = "scope-index";

    private MasterKeyProvider keyProvider;
    private Provider provider;
    /** Data keys generated so far; key i's encrypted and plaintext forms both start with byte i. */
    private final AtomicInteger generated = new AtomicInteger();

    @Before
    public void setUp() throws Exception {
        super.setUp();
        keyProvider = mock(MasterKeyProvider.class);
        when(keyProvider.generateDataPair()).thenAnswer(inv -> {
            byte n = (byte) generated.incrementAndGet();
            byte[] plain = new byte[32];
            byte[] encrypted = new byte[48];
            plain[0] = n;
            encrypted[0] = n;
            return new DataKeyPair(plain, encrypted);
        });
        when(keyProvider.decryptKey(any())).thenAnswer(inv -> {
            byte[] plain = new byte[32];
            plain[0] = ((byte[]) inv.getArgument(0))[0];
            return plain;
        });
        provider = Security.getProvider("SunJCE");
        CryptoMetricsService.initialize(mock(MetricsRegistry.class));

        MasterKeyHealthMonitor.reset();
        NodeLevelKeyCache.reset();
        Client client = mock(Client.class);
        AdminClient adminClient = mock(AdminClient.class);
        IndicesAdminClient indicesAdminClient = mock(IndicesAdminClient.class);
        @SuppressWarnings("unchecked")
        ActionFuture<AcknowledgedResponse> future = (ActionFuture<AcknowledgedResponse>) mock(ActionFuture.class);
        when(client.admin()).thenReturn(adminClient);
        when(adminClient.indices()).thenReturn(indicesAdminClient);
        when(indicesAdminClient.updateSettings(any())).thenReturn(future);
        when(future.actionGet()).thenReturn(mock(AcknowledgedResponse.class));
        MasterKeyHealthMonitor.initialize(Settings.EMPTY, client, mock(ClusterService.class));
        NodeLevelKeyCache.initialize(Settings.EMPTY, MasterKeyHealthMonitor.getInstance());
        ShardKeyResolverRegistry.clearCache();
    }

    @After
    public void tearDown() throws Exception {
        ShardKeyResolverRegistry.clearCache();
        MasterKeyHealthMonitor.reset();
        NodeLevelKeyCache.reset();
        super.tearDown();
    }

    private KeyResolver resolver(Path indexDir, int shardId) throws Exception {
        Files.createDirectories(indexDir);
        Directory directory = FSDirectory.open(indexDir);
        return ShardKeyResolverRegistry.getOrCreateResolver(UUID, directory, provider, keyProvider, shardId, NAME);
    }

    /** Which generated data key {@code key} is (see {@link #generated}). */
    private static int keyNumber(Key key) {
        return key.getEncoded()[0];
    }

    /** What the node does when the index's last shard leaves it: drop its entries, delete the directory. */
    private static void indexLeavesNode(Path indexDir) throws Exception {
        ShardKeyResolverRegistry.removeResolvers(indexDir);
        IOUtils.rm(indexDir);
    }

    public void testScopeIsPartOfTheKey() {
        ShardCacheKey a = new ShardCacheKey(UUID, 0, NAME, "/data/a/indices/" + UUID);
        assertEquals(a, new ShardCacheKey(UUID, 0, "other-name", "/data/a/indices/" + UUID));
        assertNotEquals(a, new ShardCacheKey(UUID, 0, NAME, "/data/b/indices/" + UUID));
        assertNotEquals(a, new ShardCacheKey(UUID, 0, NAME));
        assertEquals(new ShardCacheKey(UUID, 0, NAME), new ShardCacheKey(UUID, 0, NAME, ""));
        assertEquals(ShardCacheKey.scopeOf(Path.of("/data/a/../a/indices/x")), ShardCacheKey.scopeOf(Path.of("/data/a/indices/x")));
    }

    /** Two nodes in one JVM: each has its own resolver and cached key, and one dropping its own keeps the other's. */
    public void testCopiesOnDifferentNodesHaveSeparateEntries() throws Exception {
        Path nodeA = createTempDir().resolve(UUID);
        Path nodeB = createTempDir().resolve(UUID);
        KeyResolver onA = resolver(nodeA, 0);
        KeyResolver onB = resolver(nodeB, 0);
        assertNotSame(onA, onB);
        onA.getDataKey();
        onB.getDataKey();
        assertEquals(2, NodeLevelKeyCache.getInstance().size());

        indexLeavesNode(nodeA);

        ShardCacheKey keyOnB = ((DefaultKeyResolver) onB).cacheKey();
        assertSame(onB, ShardKeyResolverRegistry.getResolver(keyOnB));
        assertNull(ShardKeyResolverRegistry.getResolver(((DefaultKeyResolver) onA).cacheKey()));
        assertTrue(NodeLevelKeyCache.getInstance().isKeyPresentInCache(keyOnB));
        assertFalse(NodeLevelKeyCache.getInstance().isKeyPresentInCache(((DefaultKeyResolver) onA).cacheKey()));
        // B still loads its key after its cached copy expires.
        NodeLevelKeyCache.getInstance().clear();
        assertNotNull(onB.getDataKey());
    }

    /** The index comes back after the node deleted its directory: a new resolver writes a keyfile there. */
    public void testShardReturningAfterTheDirectoryWasDeletedWritesAKeyfile() throws Exception {
        Path indexDir = createTempDir().resolve(UUID);
        KeyResolver before = resolver(indexDir, 0);
        before.getDataKey();

        indexLeavesNode(indexDir);
        KeyResolver after = resolver(indexDir, 0);

        assertNotSame(before, after);
        assertTrue(Files.exists(indexDir.resolve("keyfile")));
        NodeLevelKeyCache.getInstance().clear();
        assertEquals(2, keyNumber(after.getDataKey()));
    }

    /** The shard comes back before the node deleted the directory: the new resolver reads the same key. */
    public void testShardReturningToAnExistingDirectoryKeepsItsKey() throws Exception {
        Path indexDir = createTempDir().resolve(UUID);
        KeyResolver before = resolver(indexDir, 0);
        int key = keyNumber(before.getDataKey());

        ShardKeyResolverRegistry.removeResolvers(indexDir);
        KeyResolver after = resolver(indexDir, 0);

        assertNotSame(before, after);
        assertEquals(key, keyNumber(after.getDataKey()));
        assertEquals("no new key generated", 1, generated.get());
    }

    /**
     * The node held shard 0 and gave the index away; shard 1, which it never had, comes back first and writes
     * a new keyfile, then shard 0 comes back. Both must use the key in the keyfile, also after the cached
     * keys expire.
     */
    public void testShardsReturningInAnyOrderUseTheKeyfileKey() throws Exception {
        Path indexDir = createTempDir().resolve(UUID);
        KeyResolver shard0 = resolver(indexDir, 0);
        assertEquals(1, keyNumber(shard0.getDataKey()));

        indexLeavesNode(indexDir);
        KeyResolver shard1 = resolver(indexDir, 1);
        KeyResolver shard0Again = resolver(indexDir, 0);

        int keyfileKey = Files.readAllBytes(indexDir.resolve("keyfile"))[4]; // after the length prefix
        assertEquals(2, keyfileKey);
        assertEquals(keyfileKey, keyNumber(shard1.getDataKey()));
        assertEquals(keyfileKey, keyNumber(shard0Again.getDataKey()));
        NodeLevelKeyCache.getInstance().clear();
        assertEquals(keyfileKey, keyNumber(shard0Again.getDataKey()));
        assertTrue(Arrays.equals(shard1.getDataKey().getEncoded(), shard0Again.getDataKey().getEncoded()));
    }

    /** Removing by directory takes every shard of the index in it, and nothing else. */
    public void testRemoveResolversTakesOnlyThatDirectory() throws Exception {
        Path nodeA = createTempDir().resolve(UUID);
        Path nodeB = createTempDir().resolve(UUID);
        resolver(nodeA, 0);
        resolver(nodeA, 1);
        resolver(nodeB, 0);
        assertEquals(3, ShardKeyResolverRegistry.getCacheSize());

        assertEquals(2, ShardKeyResolverRegistry.removeResolvers(nodeA));
        assertEquals(1, ShardKeyResolverRegistry.getCacheSize());
        assertTrue(ShardKeyResolverRegistry.hasResolver(UUID, 0, NAME));
        assertFalse(ShardKeyResolverRegistry.hasResolver(UUID, 1, NAME));
        assertEquals(0, ShardKeyResolverRegistry.removeResolvers(nodeA));
    }
}
