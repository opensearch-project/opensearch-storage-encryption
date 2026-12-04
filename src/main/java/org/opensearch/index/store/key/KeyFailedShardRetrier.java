/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.index.store.key;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.action.admin.cluster.reroute.ClusterRerouteRequest;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.ClusterStateUpdateTask;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.routing.IndexRoutingTable;
import org.opensearch.cluster.routing.IndexShardRoutingTable;
import org.opensearch.cluster.routing.RoutingTable;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.UnassignedInfo;
import org.opensearch.cluster.routing.allocation.decider.MaxRetryAllocationDecider;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.Priority;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Setting.Property;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.index.shard.ShardId;
import org.opensearch.index.IndexModule;
import org.opensearch.index.store.CryptoDirectoryFactory;
import org.opensearch.transport.client.Client;

/**
 * Retries the allocation of shards of encrypted indices that ran out of allocation retries on a key
 * error, so they recover on their own once the key provider is reachable again.
 *
 * <p>A shard opens only after its node loads the index's key: it decrypts the keyfile, or writes a new
 * one with a key the provider generates. While the key provider is unreachable, every open fails, so a
 * shard that has to open then (on a restarted node, as a new replica, or as a relocation target) fails
 * {@code index.allocation.max_retries} times in quick succession and stays unassigned. Nothing retries
 * it: {@link MasterKeyHealthMonitor} retries failed shards only after it lifts the blocks of a critical
 * key failure, and a transient one applies none. After a full cluster restart no node has a resolver for
 * the index at all, so no node-local health check covers it either.
 *
 * <p>This works from the cluster state instead, and only on the elected cluster manager. Each check finds
 * the unassigned shards of {@code cryptofs} indices whose last failure was a {@link KeyCacheException}
 * and that have used up their allocation retries. For those that are due, it resets their failure count
 * in a cluster state update and then requests a reroute, so the allocator tries them again. Only these
 * shards are reset; unlike {@code retry_failed}, shards that failed for other reasons keep their count.
 *
 * <p>Each shard copy (shard id and primary or replica) has its own backoff: the first retry is right
 * away, then 1, 2, 5 and 10 times {@code node.store.crypto.key_failed_shard_retry_initial_backoff}
 * (1 minute) after each retry, then every 30 times it. A shard's backoff advances only when its reset was
 * applied, and it is kept while the shard is initializing or failing again after a retry; it is dropped
 * once the shard starts, its index is deleted, or it fails for another reason. If the provider is still
 * unreachable, a retried shard fails {@code max_retries} times again, as it did before.
 *
 * <p>{@code node.store.crypto.key_failed_shard_retry_enabled} (dynamic, default true) turns it off.
 */
public final class KeyFailedShardRetrier implements Closeable {

    private static final Logger logger = LogManager.getLogger(KeyFailedShardRetrier.class);

    /** Whether the elected cluster manager retries shards stuck on a key error. Dynamic. */
    public static final Setting<Boolean> ENABLED_SETTING = Setting
        .boolSetting("node.store.crypto.key_failed_shard_retry_enabled", true, Property.NodeScope, Property.Dynamic);

    /** How often the elected cluster manager looks for shards stuck on a key error. */
    public static final Setting<TimeValue> CHECK_INTERVAL_SETTING = Setting
        .positiveTimeSetting("node.store.crypto.key_failed_shard_retry_check_interval", TimeValue.timeValueSeconds(30), Property.NodeScope);

    /**
     * The wait after a shard's first retry while it is still stuck. Later waits are 2, 5, 10 and then 30
     * times this.
     */
    public static final Setting<TimeValue> INITIAL_BACKOFF_SETTING = Setting
        .positiveTimeSetting("node.store.crypto.key_failed_shard_retry_initial_backoff", TimeValue.timeValueMinutes(1), Property.NodeScope);

    static final int[] BACKOFF_MULTIPLIERS = { 1, 2, 5, 10, 30 };

    private static final int MAX_SHARDS_LOGGED = 5;

    private final Client client;
    private final ClusterService clusterService;
    private final LongSupplier nowMillis;
    private final long checkIntervalMillis;
    private final long initialBackoffMillis;
    private final ScheduledExecutorService executor;

    private volatile boolean enabled;

    // Guarded by this: the check thread and the cluster manager's state update callbacks both use them.
    private final Map<ShardCopy, Backoff> backoffs = new HashMap<>();
    private boolean resetInFlight;
    private boolean rerouteNeeded;

    /**
     * Creates a retrier and follows updates of {@link #ENABLED_SETTING}. It does nothing until
     * {@link #start()}.
     *
     * @param settings the node settings
     * @param client the client that requests reroutes
     * @param clusterService the cluster service whose state is checked and updated
     */
    public KeyFailedShardRetrier(Settings settings, Client client, ClusterService clusterService) {
        this(
            ENABLED_SETTING.get(settings),
            CHECK_INTERVAL_SETTING.get(settings),
            INITIAL_BACKOFF_SETTING.get(settings),
            client,
            clusterService,
            System::currentTimeMillis
        );
        clusterService.getClusterSettings().addSettingsUpdateConsumer(ENABLED_SETTING, this::setEnabled);
    }

    KeyFailedShardRetrier(
        boolean enabled,
        TimeValue checkInterval,
        TimeValue initialBackoff,
        Client client,
        ClusterService clusterService,
        LongSupplier nowMillis
    ) {
        this.enabled = enabled;
        this.client = client;
        this.clusterService = clusterService;
        this.nowMillis = nowMillis;
        this.checkIntervalMillis = checkInterval.millis();
        this.initialBackoffMillis = initialBackoff.millis();
        this.executor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "encryption-key-failed-shard-retry");
            thread.setDaemon(true);
            return thread;
        });
    }

    /** Starts the periodic check. */
    public void start() {
        executor.scheduleWithFixedDelay(this::runCheck, checkIntervalMillis, checkIntervalMillis, TimeUnit.MILLISECONDS);
    }

    void setEnabled(boolean enabled) {
        this.enabled = enabled;
        logger.info("Retrying shards stuck on a key error is {}", enabled ? "enabled" : "disabled");
    }

    // A periodic task that throws is never run again, so nothing may escape it.
    private void runCheck() {
        try {
            check();
        } catch (Throwable t) {
            logger.warn("Checking for shards stuck on a key error failed", t);
        }
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }

    /** One check: on the elected cluster manager, retries the shards stuck on a key error whose backoff has passed. */
    synchronized void check() {
        // Until the node has its first cluster state, there is nothing to check (and state() asserts).
        if (!enabled || clusterService.getClusterApplierService().isInitialClusterStateSet() == false) {
            backoffs.clear();
            return;
        }
        ClusterState state = clusterService.state();
        if (state == null || !state.nodes().isLocalNodeElectedClusterManager()) {
            backoffs.clear();
            return;
        }
        // Keep the backoff of copies still recovering from a key failure (unassigned or initializing,
        // whatever their failure count), drop the rest.
        backoffs.keySet().retainAll(copiesWithKeyFailure(state));
        if (resetInFlight) {
            return;
        }
        if (rerouteNeeded) {
            reroute();
        }
        long now = nowMillis.getAsLong();
        Set<ShardCopy> due = new HashSet<>();
        for (ShardRouting shard : stuckShards(state)) {
            ShardCopy copy = ShardCopy.of(shard);
            Backoff backoff = backoffs.get(copy);
            if (backoff == null || now >= backoff.nextRetryAtMillis) {
                due.add(copy);
            }
        }
        if (due.isEmpty()) {
            return;
        }
        resetInFlight = true;
        clusterService.submitStateUpdateTask("reset allocation failures of shards stuck on a key error", new ResetTask(due, now));
    }

    private final class ResetTask extends ClusterStateUpdateTask {
        private final Set<ShardCopy> due;
        private final long submittedAtMillis;
        private Set<ShardCopy> reset = Collections.emptySet();

        ResetTask(Set<ShardCopy> due, long submittedAtMillis) {
            super(Priority.NORMAL);
            this.due = due;
            this.submittedAtMillis = submittedAtMillis;
        }

        @Override
        public ClusterState execute(ClusterState currentState) {
            Set<ShardCopy> resetNow = new HashSet<>();
            ClusterState newState = resetFailedAllocations(currentState, due, resetNow);
            reset = resetNow;
            return newState;
        }

        @Override
        public void clusterStateProcessed(String source, ClusterState oldState, ClusterState newState) {
            List<String> retried = new ArrayList<>();
            synchronized (KeyFailedShardRetrier.this) {
                resetInFlight = false;
                for (ShardCopy copy : reset) {
                    Backoff backoff = backoffs.computeIfAbsent(copy, c -> new Backoff());
                    backoff.nextRetryAtMillis = submittedAtMillis + initialBackoffMillis * BACKOFF_MULTIPLIERS[Math
                        .min(backoff.attempts, BACKOFF_MULTIPLIERS.length - 1)];
                    backoff.attempts++;
                    if (retried.size() < MAX_SHARDS_LOGGED) {
                        retried.add(copy + " (attempt " + backoff.attempts + ")");
                    }
                }
            }
            if (reset.isEmpty()) {
                return;
            }
            logger
                .info(
                    "Reset the allocation failures of {} shard(s) of encrypted indices that ran out of retries on a key error, e.g. {}",
                    reset.size(),
                    String.join(", ", retried)
                );
            reroute();
        }

        @Override
        public void onFailure(String source, Exception e) {
            synchronized (KeyFailedShardRetrier.this) {
                resetInFlight = false;
            }
            // No backoff advanced: the next check tries again.
            logger.warn("Resetting the allocation failures of shards stuck on a key error failed", e);
        }
    }

    // Asks the allocator to assign the shards whose failure count was reset. Doesn't reset any.
    private void reroute() {
        synchronized (this) {
            rerouteNeeded = false;
        }
        client.admin().cluster().reroute(new ClusterRerouteRequest(), ActionListener.wrap(response -> {}, e -> {
            synchronized (KeyFailedShardRetrier.this) {
                rerouteNeeded = true;
            }
            logger.warn("Reroute after resetting shards stuck on a key error failed; the next check retries it", e);
        }));
    }

    /**
     * Returns {@code state} with the allocation failure count of its stuck shards in {@code copies} reset,
     * as {@code retry_failed} resets it, and adds the copies it reset to {@code reset}. Other shards are
     * untouched.
     */
    static ClusterState resetFailedAllocations(ClusterState state, Set<ShardCopy> copies, Set<ShardCopy> reset) {
        Set<ShardRouting> stuck = Collections.newSetFromMap(new java.util.IdentityHashMap<>());
        for (ShardRouting shard : stuckShards(state)) {
            if (copies.contains(ShardCopy.of(shard))) {
                stuck.add(shard);
            }
        }
        if (stuck.isEmpty()) {
            return state;
        }
        RoutingTable.Builder routing = RoutingTable.builder(state.routingTable());
        for (IndexRoutingTable indexRouting : state.routingTable()) {
            boolean changed = false;
            IndexRoutingTable.Builder indexBuilder = new IndexRoutingTable.Builder(indexRouting.getIndex());
            for (IndexShardRoutingTable shardTable : indexRouting) {
                IndexShardRoutingTable.Builder shardBuilder = new IndexShardRoutingTable.Builder(shardTable.shardId());
                for (ShardRouting shard : shardTable) {
                    if (stuck.contains(shard)) {
                        shardBuilder.addShard(withFailuresReset(shard));
                        reset.add(ShardCopy.of(shard));
                        changed = true;
                    } else {
                        shardBuilder.addShard(shard);
                    }
                }
                indexBuilder.addIndexShard(shardBuilder.build());
            }
            if (changed) {
                routing.add(indexBuilder);
            }
        }
        return ClusterState.builder(state).routingTable(routing.build()).build();
    }

    // The same UnassignedInfo as retry_failed gives a shard (AllocationService#resetFailedAllocationCounter).
    private static ShardRouting withFailuresReset(ShardRouting shard) {
        UnassignedInfo info = shard.unassignedInfo();
        return shard
            .updateUnassigned(
                new UnassignedInfo(
                    UnassignedInfo.Reason.MANUAL_ALLOCATION,
                    info.getMessage(),
                    info.getFailure(),
                    0,
                    info.getUnassignedTimeInNanos(),
                    info.getUnassignedTimeInMillis(),
                    info.isDelayed(),
                    info.getLastAllocationStatus(),
                    Collections.emptySet()
                ),
                shard.recoverySource()
            );
    }

    /**
     * The unassigned shards of {@code cryptofs} indices whose last allocation failed on a key error and that
     * have used up {@code index.allocation.max_retries}, so the allocator won't try them again by itself.
     */
    static List<ShardRouting> stuckShards(ClusterState state) {
        List<ShardRouting> stuck = new ArrayList<>();
        forEachEncryptedShard(state, (shard, maxRetries) -> {
            UnassignedInfo info = shard.unassignedInfo();
            if (shard.unassigned()
                && info != null
                && info.getReason() == UnassignedInfo.Reason.ALLOCATION_FAILED
                && info.getNumFailedAllocations() >= maxRetries
                && isKeyFailure(info.getDetails())) {
                stuck.add(shard);
            }
        });
        return stuck;
    }

    /**
     * The copies of {@code cryptofs} shards that aren't active and whose last failure was a key error:
     * stuck, initializing after a retry, or failing again with retries left.
     */
    static Set<ShardCopy> copiesWithKeyFailure(ClusterState state) {
        Set<ShardCopy> copies = new HashSet<>();
        forEachEncryptedShard(state, (shard, maxRetries) -> {
            UnassignedInfo info = shard.unassignedInfo();
            if (!shard.active() && info != null && isKeyFailure(info.getDetails())) {
                copies.add(ShardCopy.of(shard));
            }
        });
        return copies;
    }

    private interface ShardVisitor {
        void visit(ShardRouting shard, int maxRetries);
    }

    private static void forEachEncryptedShard(ClusterState state, ShardVisitor visitor) {
        for (IndexRoutingTable indexRouting : state.routingTable()) {
            IndexMetadata metadata = state.metadata().index(indexRouting.getIndex());
            if (metadata == null
                || !CryptoDirectoryFactory.STORE_TYPE.equals(IndexModule.INDEX_STORE_TYPE_SETTING.get(metadata.getSettings()))) {
                continue;
            }
            int maxRetries = MaxRetryAllocationDecider.SETTING_ALLOCATION_MAX_RETRY.get(metadata.getSettings());
            for (IndexShardRoutingTable shardTable : indexRouting) {
                for (ShardRouting shard : shardTable) {
                    visitor.visit(shard, maxRetries);
                }
            }
        }
    }

    /**
     * Whether an allocation failure was a {@link KeyCacheException}: by its class name when the shard failed
     * on the cluster manager itself, or by the name a failure from another node is serialized under.
     */
    static boolean isKeyFailure(String details) {
        return details != null && (details.contains(KeyCacheException.class.getSimpleName()) || details.contains("key_cache_exception"));
    }

    /** A shard copy as the retry backoff tracks it: the copies of one shard that are replicas share one. */
    static final class ShardCopy {
        final ShardId shardId;
        final boolean primary;

        ShardCopy(ShardId shardId, boolean primary) {
            this.shardId = shardId;
            this.primary = primary;
        }

        static ShardCopy of(ShardRouting shard) {
            return new ShardCopy(shard.shardId(), shard.primary());
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof ShardCopy)) {
                return false;
            }
            ShardCopy other = (ShardCopy) o;
            return primary == other.primary && shardId.equals(other.shardId);
        }

        @Override
        public int hashCode() {
            return Objects.hash(shardId, primary);
        }

        @Override
        public String toString() {
            return shardId + (primary ? "[p]" : "[r]");
        }
    }

    private static final class Backoff {
        int attempts;
        long nextRetryAtMillis;
    }
}
