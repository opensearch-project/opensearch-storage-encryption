/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.index.store.key;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import org.opensearch.Version;
import org.opensearch.action.admin.cluster.reroute.ClusterRerouteRequest;
import org.opensearch.cluster.ClusterName;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.ClusterStateUpdateTask;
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
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.store.key.KeyFailedShardRetrier.ShardCopy;
import org.opensearch.test.OpenSearchTestCase;
import org.opensearch.transport.client.AdminClient;
import org.opensearch.transport.client.Client;
import org.opensearch.transport.client.ClusterAdminClient;

public class KeyFailedShardRetrierTests extends OpenSearchTestCase {

    private static final String REMOTE_KEY_FAILURE =
        "failed to create shard, failure NotSerializableExceptionWrapper[key_cache_exception: Error encountered for index 'idx']";
    private static final String DISK_FAILURE = "failed to create shard, failure IOException[disk full]";

    private final DiscoveryNode localNode = new DiscoveryNode("local", buildNewFakeTransportAddress(), Version.CURRENT);
    private final DiscoveryNode otherNode = new DiscoveryNode("other", buildNewFakeTransportAddress(), Version.CURRENT);

    private final IndexMetadata encrypted = index("encrypted", "cryptofs", 2);
    private final IndexMetadata other = index("other", "cryptofs", 1);

    public void testIsKeyFailure() {
        assertTrue(KeyFailedShardRetrier.isKeyFailure(REMOTE_KEY_FAILURE));
        assertTrue(KeyFailedShardRetrier.isKeyFailure("failed to create shard, failure KeyCacheException[Error encountered]"));
        assertFalse(KeyFailedShardRetrier.isKeyFailure(DISK_FAILURE));
        assertFalse(KeyFailedShardRetrier.isKeyFailure(null));
    }

    public void testStuckShardsAreKeyFailuresOfEncryptedIndicesThatRanOutOfRetries() {
        IndexMetadata many = index("many", "cryptofs", 4);
        IndexMetadata plain = index("plain", "fs", 1);
        ShardRouting stuck = unassigned(many, 0, true, UnassignedInfo.Reason.ALLOCATION_FAILED, REMOTE_KEY_FAILURE, 5);
        ShardRouting retriesLeft = unassigned(many, 1, true, UnassignedInfo.Reason.ALLOCATION_FAILED, REMOTE_KEY_FAILURE, 4);
        ShardRouting otherFailure = unassigned(many, 2, true, UnassignedInfo.Reason.ALLOCATION_FAILED, DISK_FAILURE, 5);
        ShardRouting notFailed = unassigned(many, 3, true, UnassignedInfo.Reason.NODE_LEFT, REMOTE_KEY_FAILURE, 0);
        ShardRouting plainIndex = unassigned(plain, 0, true, UnassignedInfo.Reason.ALLOCATION_FAILED, REMOTE_KEY_FAILURE, 5);
        ClusterState state = state(
            localNode.getId(),
            List.of(many, plain),
            List.of(stuck, retriesLeft, otherFailure, notFailed, plainIndex)
        );

        assertEquals(List.of(stuck), KeyFailedShardRetrier.stuckShards(state));
    }

    public void testHonoursTheIndexMaxRetries() {
        IndexMetadata lowRetries = IndexMetadata
            .builder("low")
            .settings(settings("cryptofs").put("index.allocation.max_retries", 2))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        ShardRouting stuck = unassigned(lowRetries, 0, true, UnassignedInfo.Reason.ALLOCATION_FAILED, REMOTE_KEY_FAILURE, 2);

        assertEquals(List.of(stuck), KeyFailedShardRetrier.stuckShards(state(localNode.getId(), List.of(lowRetries), List.of(stuck))));
    }

    public void testResetsOnlyTheSelectedKeyFailedShards() {
        ShardRouting keyStuck = unassigned(encrypted, 0, true, UnassignedInfo.Reason.ALLOCATION_FAILED, REMOTE_KEY_FAILURE, 5);
        ShardRouting diskStuck = unassigned(encrypted, 1, true, UnassignedInfo.Reason.ALLOCATION_FAILED, DISK_FAILURE, 5);
        ShardRouting otherKeyStuck = unassigned(other, 0, true, UnassignedInfo.Reason.ALLOCATION_FAILED, REMOTE_KEY_FAILURE, 5);
        ClusterState state = state(localNode.getId(), List.of(encrypted, other), List.of(keyStuck, diskStuck, otherKeyStuck));

        Set<ShardCopy> reset = new HashSet<>();
        ClusterState newState = KeyFailedShardRetrier
            .resetFailedAllocations(state, Set.of(ShardCopy.of(keyStuck), ShardCopy.of(diskStuck)), reset);

        assertEquals(Set.of(ShardCopy.of(keyStuck)), reset);
        UnassignedInfo info = shard(newState, keyStuck).unassignedInfo();
        assertEquals(0, info.getNumFailedAllocations());
        assertEquals(UnassignedInfo.Reason.MANUAL_ALLOCATION, info.getReason());
        assertTrue("keeps the failure it last had", KeyFailedShardRetrier.isKeyFailure(info.getDetails()));
        // A shard that failed for another reason, and a key-failed one that wasn't selected, keep their count.
        assertEquals(5, shard(newState, diskStuck).unassignedInfo().getNumFailedAllocations());
        assertEquals(5, shard(newState, otherKeyStuck).unassignedInfo().getNumFailedAllocations());
        assertEquals(List.of(shard(newState, otherKeyStuck)), KeyFailedShardRetrier.stuckShards(newState));
    }

    public void testNothingToResetLeavesTheStateAlone() {
        ShardRouting diskStuck = unassigned(encrypted, 0, true, UnassignedInfo.Reason.ALLOCATION_FAILED, DISK_FAILURE, 5);
        ClusterState state = state(localNode.getId(), List.of(encrypted), List.of(diskStuck));

        Set<ShardCopy> reset = new HashSet<>();
        assertSame(state, KeyFailedShardRetrier.resetFailedAllocations(state, Set.of(ShardCopy.of(diskStuck)), reset));
        assertTrue(reset.isEmpty());
    }

    public void testRetriesRightAwayThenBacksOff() {
        Fixture f = new Fixture();
        f.stuck(0);

        f.checkAndApply();
        f.assertResets(1);
        f.assertNotStuck(0);
        f.assertReroutes(1);

        f.stuck(0);
        f.checkAndApply(); // within the 1 s backoff
        f.assertResets(1);

        f.now.addAndGet(1_000);
        f.checkAndApply();
        f.assertResets(2);

        f.stuck(0);
        f.now.addAndGet(1_999); // the second wait is 2 s
        f.checkAndApply();
        f.assertResets(2);
        f.now.addAndGet(1);
        f.checkAndApply();
        f.assertResets(3);

        for (int multiplier : new int[] { 5, 10, 30, 30 }) {
            f.stuck(0);
            f.now.addAndGet(multiplier * 1_000L - 1);
            f.checkAndApply();
            f.now.addAndGet(1);
            f.checkAndApply();
        }
        f.assertResets(7);
    }

    public void testBackoffIsKeptWhileTheRetriedShardIsRecovering() {
        Fixture f = new Fixture();
        f.stuck(0);
        f.checkAndApply();
        f.now.addAndGet(1_000);
        f.stuck(0);
        f.checkAndApply();
        f.assertResets(2);

        // The retried copy initializes, then fails again with retries left: still a key failure.
        ShardRouting failing = unassigned(encrypted, 0, false, UnassignedInfo.Reason.ALLOCATION_FAILED, REMOTE_KEY_FAILURE, 2);
        f.state.set(state(localNode.getId(), List.of(encrypted), List.of(failing.initialize(localNode.getId(), null, -1))));
        f.checkAndApply();
        f.state.set(state(localNode.getId(), List.of(encrypted), List.of(failing)));
        f.checkAndApply();

        f.stuck(0);
        f.checkAndApply(); // only 0 s passed: the 2 s backoff still applies
        f.assertResets(2);
        f.now.addAndGet(2_000);
        f.checkAndApply();
        f.assertResets(3);
    }

    public void testBackoffRestartsOnceTheShardStarts() {
        Fixture f = new Fixture();
        f.stuck(0);
        f.checkAndApply();
        f.now.addAndGet(1_000);
        f.stuck(0);
        f.checkAndApply();
        f.assertResets(2);

        ShardRouting started = unassigned(encrypted, 0, false, UnassignedInfo.Reason.ALLOCATION_FAILED, REMOTE_KEY_FAILURE, 1)
            .initialize(localNode.getId(), null, -1)
            .moveToStarted();
        f.state.set(state(localNode.getId(), List.of(encrypted), List.of(started)));
        f.checkAndApply();

        f.stuck(0);
        f.checkAndApply(); // right away again, though only 0 s passed
        f.assertResets(3);
    }

    public void testEachShardHasItsOwnBackoff() {
        Fixture f = new Fixture();
        f.stuck(0);
        f.checkAndApply();
        for (int multiplier : new int[] { 1, 2, 5, 10 }) {
            f.stuck(0);
            f.now.addAndGet(multiplier * 1_000L);
            f.checkAndApply();
        }
        f.assertResets(5);

        // Shard 0 now waits 30 s; shard 1, newly stuck, is retried right away, and shard 0 isn't reset.
        f.stuck(0, 1);
        f.checkAndApply();
        f.assertResets(6);
        assertEquals(List.of(ShardCopy.of(stuckCopy(1))), f.lastReset());
        assertEquals(5, shard(f.state.get(), stuckCopy(0)).unassignedInfo().getNumFailedAllocations());
    }

    public void testAFailedResetDoesNotAdvanceTheBackoff() {
        Fixture f = new Fixture();
        f.stuck(0);
        f.retrier.check();
        f.failPending();

        f.retrier.check(); // right away again
        f.applyPending();
        f.assertResets(1);
        f.stuck(0);
        f.checkAndApply(); // and the first wait is still 1 s
        f.assertResets(1);
    }

    public void testNoNewResetWhileOneIsInFlight() {
        Fixture f = new Fixture();
        f.stuck(0);
        f.retrier.check();
        f.retrier.check();
        assertEquals(1, f.pending.size());
    }

    public void testAFailedRerouteIsRetriedOnTheNextCheck() {
        Fixture f = new Fixture();
        f.rerouteFails.set(true);
        f.stuck(0);
        f.checkAndApply();
        f.assertReroutes(1);

        f.rerouteFails.set(false);
        f.checkAndApply();
        f.assertReroutes(2);
        f.checkAndApply();
        f.assertReroutes(2);
    }

    public void testOnlyTheElectedClusterManagerRetries() {
        Fixture f = new Fixture();
        f.state.set(f.stuckState(otherNode.getId(), 0));

        f.retrier.check();

        assertTrue(f.pending.isEmpty());
    }

    public void testWaitsForTheFirstClusterState() {
        Fixture f = new Fixture();
        f.initialStateSet.set(false);
        f.stuck(0);

        f.retrier.check();
        assertTrue(f.pending.isEmpty());

        f.initialStateSet.set(true);
        f.checkAndApply();
        f.assertResets(1);
    }

    public void testDisabledDoesNothing() {
        Fixture f = new Fixture();
        f.retrier.setEnabled(false);
        f.stuck(0);

        f.retrier.check();
        assertTrue(f.pending.isEmpty());

        f.retrier.setEnabled(true);
        f.checkAndApply();
        f.assertResets(1);
    }

    public void testNothingStuckMeansNoReset() {
        Fixture f = new Fixture();
        f.state.set(state(localNode.getId(), List.of(), List.of()));

        f.retrier.check();

        assertTrue(f.pending.isEmpty());
        f.assertReroutes(0);
    }

    private ShardRouting stuckCopy(int shard) {
        return unassigned(encrypted, shard, false, UnassignedInfo.Reason.ALLOCATION_FAILED, REMOTE_KEY_FAILURE, 5);
    }

    private class Fixture {
        final AtomicReference<ClusterState> state = new AtomicReference<>();
        final AtomicLong now = new AtomicLong(1_000_000);
        final AtomicBoolean initialStateSet = new AtomicBoolean(true);
        final AtomicBoolean rerouteFails = new AtomicBoolean(false);
        final List<ClusterStateUpdateTask> pending = new ArrayList<>();
        final List<List<ShardCopy>> resets = new ArrayList<>();
        final List<ClusterRerouteRequest> reroutes = new ArrayList<>();
        final KeyFailedShardRetrier retrier;

        @SuppressWarnings("unchecked")
        Fixture() {
            ClusterService clusterService = mock(ClusterService.class);
            ClusterApplierService applier = mock(ClusterApplierService.class);
            when(clusterService.getClusterApplierService()).thenReturn(applier);
            when(applier.isInitialClusterStateSet()).thenAnswer(invocation -> initialStateSet.get());
            when(clusterService.state()).thenAnswer(invocation -> state.get());
            doAnswer(invocation -> {
                pending.add(invocation.getArgument(1));
                return null;
            }).when(clusterService).submitStateUpdateTask(anyString(), any(ClusterStateUpdateTask.class));
            ClusterAdminClient clusterAdmin = mock(ClusterAdminClient.class);
            doAnswer(invocation -> {
                ClusterRerouteRequest request = invocation.getArgument(0);
                assertFalse("must not reset every failed shard", request.isRetryFailed());
                reroutes.add(request);
                ActionListener<?> listener = invocation.getArgument(1);
                if (rerouteFails.get()) {
                    listener.onFailure(new IllegalStateException("cluster manager not available"));
                }
                return null;
            }).when(clusterAdmin).reroute(any(ClusterRerouteRequest.class), any());
            Client client = mock(Client.class);
            AdminClient admin = mock(AdminClient.class);
            when(client.admin()).thenReturn(admin);
            when(admin.cluster()).thenReturn(clusterAdmin);
            retrier = new KeyFailedShardRetrier(
                true,
                TimeValue.timeValueSeconds(1),
                TimeValue.timeValueSeconds(1),
                client,
                clusterService,
                now::get
            );
        }

        ClusterState stuckState(String clusterManagerId, int... shards) {
            List<ShardRouting> routings = new ArrayList<>();
            for (int shard : shards) {
                routings.add(stuckCopy(shard));
            }
            return state(clusterManagerId, List.of(encrypted), routings);
        }

        void stuck(int... shards) {
            state.set(stuckState(localNode.getId(), shards));
        }

        void checkAndApply() {
            retrier.check();
            applyPending();
        }

        // Runs the submitted reset as the cluster manager would, and publishes its state.
        void applyPending() {
            List<ClusterStateUpdateTask> tasks = new ArrayList<>(pending);
            pending.clear();
            for (ClusterStateUpdateTask task : tasks) {
                ClusterState before = state.get();
                ClusterState after;
                try {
                    after = task.execute(before);
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
                List<ShardCopy> reset = new ArrayList<>();
                for (ShardRouting shard : KeyFailedShardRetrier.stuckShards(before)) {
                    if (!KeyFailedShardRetrier.stuckShards(after).contains(shard)) {
                        reset.add(ShardCopy.of(shard));
                    }
                }
                if (!reset.isEmpty()) {
                    resets.add(reset);
                }
                state.set(after);
                task.clusterStateProcessed("test", before, after);
            }
        }

        void failPending() {
            List<ClusterStateUpdateTask> tasks = new ArrayList<>(pending);
            pending.clear();
            for (ClusterStateUpdateTask task : tasks) {
                task.onFailure("test", new IllegalStateException("blocked"));
            }
        }

        void assertResets(int expected) {
            assertEquals(expected, resets.size());
        }

        void assertReroutes(int expected) {
            assertEquals(expected, reroutes.size());
        }

        void assertNotStuck(int shard) {
            assertEquals(0, shard(state.get(), stuckCopy(shard)).unassignedInfo().getNumFailedAllocations());
        }

        List<ShardCopy> lastReset() {
            return resets.get(resets.size() - 1);
        }
    }

    private static ShardRouting shard(ClusterState state, ShardRouting like) {
        return state
            .routingTable()
            .shardRoutingTable(like.shardId())
            .shards()
            .stream()
            .filter(s -> s.primary() == like.primary())
            .findFirst()
            .get();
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
