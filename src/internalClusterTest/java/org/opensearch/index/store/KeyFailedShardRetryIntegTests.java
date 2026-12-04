/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.index.store;

import static org.opensearch.test.hamcrest.OpenSearchAssertions.assertAcked;

import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.opensearch.action.admin.cluster.health.ClusterHealthResponse;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.health.ClusterHealthStatus;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.UnassignedInfo;
import org.opensearch.common.settings.Settings;
import org.opensearch.plugins.Plugin;
import org.opensearch.test.OpenSearchIntegTestCase;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

/**
 * A replica that can't open while the key provider is unreachable runs out of allocation retries and
 * stays unassigned; once the provider is back, the elected cluster manager retries it and it starts.
 */
@OpenSearchIntegTestCase.ClusterScope(scope = OpenSearchIntegTestCase.Scope.TEST, numDataNodes = 0)
@ThreadLeakFilters(filters = CaffeineThreadLeakFilter.class)
public class KeyFailedShardRetryIntegTests extends OpenSearchIntegTestCase {

    private static final String INDEX = "key-failed-retry";

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return Arrays.asList(CryptoDirectoryPlugin.class, ToggleableKeyProviderPlugin.class, MockCryptoPlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal) {
        return Settings
            .builder()
            .put(super.nodeSettings(nodeOrdinal))
            .put("plugins.crypto.enabled", true)
            .put("node.store.crypto.pool_size_percentage", 0.05)
            .put("node.store.crypto.warmup_percentage", 0.0)
            .put("node.store.crypto.cache_to_pool_ratio", 0.8)
            .put("node.store.crypto.key_failed_shard_retry_check_interval", "500ms")
            .put("node.store.crypto.key_failed_shard_retry_initial_backoff", "1s")
            .build();
    }

    @Override
    protected boolean addMockInternalEngine() {
        return false;
    }

    @Override
    public void tearDown() throws Exception {
        ToggleableKeyProviderPlugin.UNREACHABLE.set(false);
        super.tearDown();
    }

    public void testReplicaStuckOnUnreachableKeyProviderStartsOnceItIsBack() throws Exception {
        internalCluster().startNode();
        assertAcked(
            client()
                .admin()
                .indices()
                .prepareCreate(INDEX)
                .setSettings(
                    Settings
                        .builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put("index.store.type", "cryptofs")
                        .put("index.store.crypto.key_provider", ToggleableKeyProviderPlugin.TYPE)
                        .put("index.store.crypto.kms.key_arn", "arn:test")
                )
        );
        ensureGreen(INDEX);
        client().prepareIndex(INDEX).setId("1").setSource("field", "value").get();
        refresh(INDEX);

        // The key provider goes down, and a new node gets a replica: it has no keyfile for the index,
        // so it can't open the shard until the provider generates one.
        ToggleableKeyProviderPlugin.UNREACHABLE.set(true);
        internalCluster().startNode();
        assertAcked(
            client().admin().indices().prepareUpdateSettings(INDEX).setSettings(Settings.builder().put("index.number_of_replicas", 1))
        );

        assertBusy(() -> {
            ShardRouting replica = replica();
            assertEquals(ShardRoutingState.UNASSIGNED, replica.state());
            UnassignedInfo info = replica.unassignedInfo();
            assertEquals(UnassignedInfo.Reason.ALLOCATION_FAILED, info.getReason());
            assertTrue("used up its retries: " + info.getNumFailedAllocations(), info.getNumFailedAllocations() >= 5);
            assertTrue("failed on a key error: " + info.getDetails(), info.getDetails().contains("key_cache_exception"));
        }, 60, TimeUnit.SECONDS);

        // Without the retrier the replica would stay unassigned now; no one runs retry_failed.
        ToggleableKeyProviderPlugin.UNREACHABLE.set(false);

        assertBusy(() -> {
            ClusterHealthResponse health = client().admin().cluster().prepareHealth(INDEX).get();
            assertEquals(ClusterHealthStatus.GREEN, health.getStatus());
        }, 90, TimeUnit.SECONDS);
        assertEquals(1, client().prepareSearch(INDEX).setPreference("_replica").get().getHits().getTotalHits().value());
    }

    private ShardRouting replica() {
        ClusterState state = client().admin().cluster().prepareState().get().getState();
        List<ShardRouting> replicas = state.routingTable().index(INDEX).shard(0).replicaShards();
        assertEquals(1, replicas.size());
        return replicas.get(0);
    }
}
