/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.index.store.key;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.mockito.ArgumentCaptor;
import org.opensearch.Version;
import org.opensearch.action.admin.cluster.reroute.ClusterRerouteRequest;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.metadata.Metadata;
import org.opensearch.cluster.node.DiscoveryNode;
import org.opensearch.cluster.node.DiscoveryNodes;
import org.opensearch.cluster.routing.IndexRoutingTable;
import org.opensearch.cluster.routing.RoutingTable;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.TestShardRouting;
import org.opensearch.cluster.routing.UnassignedInfo;
import org.opensearch.cluster.service.ClusterApplierService;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.transport.client.AdminClient;
import org.opensearch.transport.client.Client;
import org.opensearch.transport.client.ClusterAdminClient;

public class KeyFailedShardRetrierTests extends OpenSearchTestCase {

    private static final String REMOTE_KEY_FAILURE =
        "failed to create shard, failure NotSerializableExceptionWrapper[key_cache_exception: Error encountered for index 'idx']";

    private final DiscoveryNode localNode = new DiscoveryNode("local", buildNewFakeTransportAddress(), Version.CURRENT);
    private final DiscoveryNode otherNode = new DiscoveryNode("other", buildNewFakeTransportAddress(), Version.CURRENT);

    public void testIsKeyFailure() {
        assertTrue(KeyFailedShardRetrier.isKeyFailure(REMOTE_KEY_FAILURE));
        assertTrue(KeyFailedShardRetrier.isKeyFailure("failed to create shard, failure KeyCacheException[Error encountered]"));
        assertFalse(KeyFailedShardRetrier.isKeyFailure("failed to create shard, failure IOException[disk full]"));
        assertFalse(KeyFailedShardRetrier.isKeyFailure(null));
    }

    public void testStuckShardsAreKeyFailuresOfEncryptedIndicesThatRanOutOfRetries() {
        IndexMetadata encrypted = index("encrypted", "cryptofs", 4);
        IndexMetadata plain = index("plain", "fs", 1);
        ShardRouting stuck = unassigned(encrypted, 0, true, UnassignedInfo.Reason.ALLOCATION_FAILED, REMOTE_KEY_FAILURE, 5);
        ShardRouting retriesLeft = unassigned(encrypted, 1, true, UnassignedInfo.Reason.ALLOCATION_FAILED, REMOTE_KEY_FAILURE, 4);
        ShardRouting otherFailure = unassigned(encrypted, 2, true, UnassignedInfo.Reason.ALLOCATION_FAILED, "failure IOException[x]", 5);
        ShardRouting notFailed = unassigned(encrypted, 3, true, UnassignedInfo.Reason.NODE_LEFT, REMOTE_KEY_FAILURE, 0);
        ShardRouting plainIndex = unassigned(plain, 0, true, UnassignedInfo.Reason.ALLOCATION_FAILED, REMOTE_KEY_FAILURE, 5);
        ClusterState state = state(
            localNode.getId(),
            List.of(encrypted, plain),
            List.of(stuck, retriesLeft, otherFailure, notFailed, plainIndex)
        );

        assertEquals(List.of(stuck), KeyFailedShardRetrier.stuckShards(state));
    }

    public void testHonoursTheIndexMaxRetries() {
        IndexMetadata encrypted = IndexMetadata
            .builder("encrypted")
            .settings(settings("cryptofs").put("index.allocation.max_retries", 2))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        ShardRouting stuck = unassigned(encrypted, 0, true, UnassignedInfo.Reason.ALLOCATION_FAILED, REMOTE_KEY_FAILURE, 2);

        assertEquals(List.of(stuck), KeyFailedShardRetrier.stuckShards(state(localNode.getId(), List.of(encrypted), List.of(stuck))));
    }

    public void testRetriesRightAwayThenBacksOff() {
        Fixture f = new Fixture();
        f.state.set(f.stuckState(localNode.getId()));

        f.retrier.check();
        f.assertReroutes(1);

        f.retrier.check(); // within the 1 s backoff
        f.assertReroutes(1);

        f.now.addAndGet(1_000);
        f.retrier.check();
        f.assertReroutes(2);

        f.now.addAndGet(1_999); // the second wait is 2 s
        f.retrier.check();
        f.assertReroutes(2);
        f.now.addAndGet(1);
        f.retrier.check();
        f.assertReroutes(3);

        for (int multiplier : new int[] { 5, 10, 30, 30 }) {
            f.now.addAndGet(multiplier * 1_000L - 1);
            f.retrier.check();
            f.now.addAndGet(1);
            f.retrier.check();
        }
        f.assertReroutes(7);
    }

    public void testBackoffRestartsOnceNothingIsStuck() {
        Fixture f = new Fixture();
        f.state.set(f.stuckState(localNode.getId()));
        f.retrier.check();
        f.now.addAndGet(1_000);
        f.retrier.check();
        f.assertReroutes(2);

        f.state.set(state(localNode.getId(), List.of(), List.of()));
        f.retrier.check();

        f.state.set(f.stuckState(localNode.getId()));
        f.retrier.check(); // right away again, though only 0 s passed
        f.assertReroutes(3);
    }

    public void testOnlyTheElectedClusterManagerRetries() {
        Fixture f = new Fixture();
        f.state.set(f.stuckState(otherNode.getId()));

        f.retrier.check();

        verify(f.clusterAdmin, never()).reroute(any(ClusterRerouteRequest.class), any());
    }

    public void testWaitsForTheFirstClusterState() {
        Fixture f = new Fixture();
        f.initialStateSet.set(false);
        f.state.set(f.stuckState(localNode.getId()));

        f.retrier.check();
        verify(f.clusterAdmin, never()).reroute(any(ClusterRerouteRequest.class), any());

        f.initialStateSet.set(true);
        f.retrier.check();
        f.assertReroutes(1);
    }

    public void testNothingStuckMeansNoReroute() {
        Fixture f = new Fixture();
        f.state.set(state(localNode.getId(), List.of(), List.of()));

        f.retrier.check();

        verify(f.clusterAdmin, never()).reroute(any(ClusterRerouteRequest.class), any());
    }

    private class Fixture {
        final AtomicReference<ClusterState> state = new AtomicReference<>();
        final AtomicLong now = new AtomicLong(1_000_000);
        final java.util.concurrent.atomic.AtomicBoolean initialStateSet = new java.util.concurrent.atomic.AtomicBoolean(true);
        final ClusterAdminClient clusterAdmin = mock(ClusterAdminClient.class);
        final KeyFailedShardRetrier retrier;

        Fixture() {
            ClusterService clusterService = mock(ClusterService.class);
            ClusterApplierService applier = mock(ClusterApplierService.class);
            when(clusterService.getClusterApplierService()).thenReturn(applier);
            when(applier.isInitialClusterStateSet()).thenAnswer(invocation -> initialStateSet.get());
            when(clusterService.state()).thenAnswer(invocation -> state.get());
            Client client = mock(Client.class);
            AdminClient admin = mock(AdminClient.class);
            when(client.admin()).thenReturn(admin);
            when(admin.cluster()).thenReturn(clusterAdmin);
            retrier = new KeyFailedShardRetrier(
                TimeValue.timeValueSeconds(1),
                TimeValue.timeValueSeconds(1),
                client,
                clusterService,
                now::get
            );
        }

        ClusterState stuckState(String clusterManagerId) {
            IndexMetadata encrypted = index("encrypted", "cryptofs", 1);
            ShardRouting stuck = unassigned(encrypted, 0, false, UnassignedInfo.Reason.ALLOCATION_FAILED, REMOTE_KEY_FAILURE, 5);
            return state(clusterManagerId, List.of(encrypted), List.of(stuck));
        }

        void assertReroutes(int expected) {
            ArgumentCaptor<ClusterRerouteRequest> requests = ArgumentCaptor.forClass(ClusterRerouteRequest.class);
            verify(clusterAdmin, times(expected)).reroute(requests.capture(), any());
            for (ClusterRerouteRequest request : requests.getAllValues()) {
                assertTrue("reroute must retry failed shards", request.isRetryFailed());
            }
        }
    }

    private static Settings.Builder settings(String storeType) {
        return Settings.builder().put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT).put("index.store.type", storeType);
    }

    private static IndexMetadata index(String name, String storeType, int shards) {
        return IndexMetadata.builder(name).settings(settings(storeType)).numberOfShards(shards).numberOfReplicas(0).build();
    }

    private static ShardRouting unassigned(
        IndexMetadata index,
        int shard,
        boolean primary,
        UnassignedInfo.Reason reason,
        String message,
        int failedAllocations
    ) {
        UnassignedInfo info = new UnassignedInfo(
            reason,
            message,
            null,
            failedAllocations,
            System.nanoTime(),
            System.currentTimeMillis(),
            false,
            UnassignedInfo.AllocationStatus.NO_ATTEMPT,
            Collections.emptySet()
        );
        return TestShardRouting
            .newShardRouting(new ShardId(index.getIndex(), shard), null, null, primary, ShardRoutingState.UNASSIGNED, info);
    }

    private ClusterState state(String clusterManagerId, List<IndexMetadata> indices, List<ShardRouting> shards) {
        Metadata.Builder metadata = Metadata.builder();
        RoutingTable.Builder routing = RoutingTable.builder();
        for (IndexMetadata index : indices) {
            metadata.put(index, false);
            IndexRoutingTable.Builder indexRouting = IndexRoutingTable.builder(index.getIndex());
            for (ShardRouting shard : shards) {
                if (shard.index().equals(index.getIndex())) {
                    indexRouting.addShard(shard);
                }
            }
            routing.add(indexRouting);
        }
        DiscoveryNodes nodes = DiscoveryNodes
            .builder()
            .add(localNode)
            .add(otherNode)
            .localNodeId(localNode.getId())
            .clusterManagerNodeId(clusterManagerId)
            .build();
        return ClusterState.builder(ClusterName.DEFAULT).metadata(metadata).routingTable(routing.build()).nodes(nodes).build();
    }
}
