/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.index.store.key;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.LongSupplier;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.action.admin.cluster.reroute.ClusterRerouteRequest;
import org.opensearch.cluster.ClusterState;
import org.opensearch.cluster.metadata.IndexMetadata;
import org.opensearch.cluster.routing.IndexRoutingTable;
import org.opensearch.cluster.routing.ShardRouting;
import org.opensearch.cluster.routing.ShardRoutingState;
import org.opensearch.cluster.routing.UnassignedInfo;
import org.opensearch.cluster.routing.allocation.decider.MaxRetryAllocationDecider;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Setting.Property;
import org.opensearch.common.settings.Settings;
import org.opensearch.common.unit.TimeValue;
import org.opensearch.core.action.ActionListener;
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
 * and that have used up their allocation retries. While there are any, it requests a reroute with
 * {@code retry_failed}: right away, then 1, 2, 5 and 10 minutes after each attempt, then every 30 minutes
 * ({@code node.store.crypto.key_failed_shard_retry_initial_backoff} sets the first wait; later ones are
 * multiples of it).
 * The schedule restarts once there are none. If the provider is still unreachable, the retried shards fail
 * again {@code max_retries} times, as they did before.
 *
 * <p>{@code retry_failed} resets the failure count of every failed shard in the cluster, not only these.
 */
public final class KeyFailedShardRetrier implements Closeable {

    private static final Logger logger = LogManager.getLogger(KeyFailedShardRetrier.class);

    /** How often the elected cluster manager looks for shards stuck on a key error. */
    public static final Setting<TimeValue> CHECK_INTERVAL_SETTING = Setting
        .positiveTimeSetting("node.store.crypto.key_failed_shard_retry_check_interval", TimeValue.timeValueSeconds(30), Property.NodeScope);

    /**
     * The wait after the first retry while shards are still stuck. Later waits are 2, 5, 10 and then 30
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

    // Only the check task reads and writes these, one run at a time.
    private int attempts;
    private long nextRetryAtMillis;

    /**
     * Creates a retrier. It does nothing until {@link #start()}.
     *
     * @param settings the node settings
     * @param client the client that requests reroutes
     * @param clusterService the cluster service whose state is checked
     */
    public KeyFailedShardRetrier(Settings settings, Client client, ClusterService clusterService) {
        this(
            CHECK_INTERVAL_SETTING.get(settings),
            INITIAL_BACKOFF_SETTING.get(settings),
            client,
            clusterService,
            System::currentTimeMillis
        );
    }

    KeyFailedShardRetrier(
        TimeValue checkInterval,
        TimeValue initialBackoff,
        Client client,
        ClusterService clusterService,
        LongSupplier nowMillis
    ) {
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

    /** One check: on the elected cluster manager, retries shards stuck on a key error when their backoff has passed. */
    void check() {
        // Until the node has its first cluster state, there is nothing to check (and state() asserts).
        if (clusterService.getClusterApplierService().isInitialClusterStateSet() == false) {
            return;
        }
        ClusterState state = clusterService.state();
        if (state == null || !state.nodes().isLocalNodeElectedClusterManager()) {
            resetBackoff();
            return;
        }
        List<ShardRouting> stuck = stuckShards(state);
        if (stuck.isEmpty()) {
            resetBackoff();
            return;
        }
        long now = nowMillis.getAsLong();
        if (now < nextRetryAtMillis) {
            return;
        }
        logger
            .info(
                "Retrying allocation of {} shard(s) of encrypted indices that ran out of retries on a key error (attempt {}), e.g. {}",
                stuck.size(),
                attempts + 1,
                describe(stuck)
            );
        ClusterRerouteRequest request = new ClusterRerouteRequest();
        request.setRetryFailed(true);
        client
            .admin()
            .cluster()
            .reroute(
                request,
                ActionListener
                    .wrap(
                        response -> logger.debug("Reroute with retry_failed acknowledged: {}", response.isAcknowledged()),
                        e -> logger.warn("Reroute with retry_failed for shards stuck on a key error failed", e)
                    )
            );
        nextRetryAtMillis = now + initialBackoffMillis * BACKOFF_MULTIPLIERS[Math.min(attempts, BACKOFF_MULTIPLIERS.length - 1)];
        attempts++;
    }

    private void resetBackoff() {
        attempts = 0;
        nextRetryAtMillis = 0;
    }

    /**
     * The unassigned shards of {@code cryptofs} indices whose last allocation failed on a key error and that
     * have used up {@code index.allocation.max_retries}, so the allocator won't try them again by itself.
     */
    static List<ShardRouting> stuckShards(ClusterState state) {
        List<ShardRouting> stuck = new ArrayList<>();
        for (IndexRoutingTable indexRouting : state.routingTable()) {
            IndexMetadata metadata = state.metadata().index(indexRouting.getIndex());
            if (metadata == null
                || !CryptoDirectoryFactory.STORE_TYPE.equals(IndexModule.INDEX_STORE_TYPE_SETTING.get(metadata.getSettings()))) {
                continue;
            }
            int maxRetries = MaxRetryAllocationDecider.SETTING_ALLOCATION_MAX_RETRY.get(metadata.getSettings());
            for (ShardRouting shard : indexRouting.shardsWithState(ShardRoutingState.UNASSIGNED)) {
                UnassignedInfo info = shard.unassignedInfo();
                if (info != null
                    && info.getReason() == UnassignedInfo.Reason.ALLOCATION_FAILED
                    && info.getNumFailedAllocations() >= maxRetries
                    && isKeyFailure(info.getDetails())) {
                    stuck.add(shard);
                }
            }
        }
        return stuck;
    }

    /**
     * Whether an allocation failure was a {@link KeyCacheException}: by its class name when the shard failed
     * on the cluster manager itself, or by the name a failure from another node is serialized under.
     */
    static boolean isKeyFailure(String details) {
        return details != null && (details.contains(KeyCacheException.class.getSimpleName()) || details.contains("key_cache_exception"));
    }

    private static String describe(List<ShardRouting> shards) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < Math.min(shards.size(), MAX_SHARDS_LOGGED); i++) {
            ShardRouting shard = shards.get(i);
            if (i > 0) {
                sb.append(", ");
            }
            sb.append(shard.shardId()).append(shard.primary() ? "[p]" : "[r]");
        }
        if (shards.size() > MAX_SHARDS_LOGGED) {
            sb.append(", ...");
        }
        return sb.toString();
    }
}
