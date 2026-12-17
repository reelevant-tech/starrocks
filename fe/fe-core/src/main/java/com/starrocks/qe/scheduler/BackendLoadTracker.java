// Copyright 2021-present StarRocks, Inc. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.starrocks.qe.scheduler;

import com.google.common.annotations.VisibleForTesting;
import com.starrocks.common.Config;
import com.starrocks.common.ThreadPoolManager;
import com.starrocks.metric.GaugeMetric;
import com.starrocks.metric.LongCounterMetric;
import com.starrocks.metric.Metric.MetricUnit;
import com.starrocks.metric.MetricLabel;
import com.starrocks.metric.MetricRepo;
import com.starrocks.rpc.ThriftConnectionPool;
import com.starrocks.rpc.ThriftRPCRequestExecutor;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.Frontend;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TResourceUsage;
import com.starrocks.thrift.TUpdateResourceUsageRequest;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.DoubleSupplier;

/**
 * The load of the backends as this frontend sees it, for the load-aware location choice of prefer_replica_location.
 *
 * <p>Every report_resource_usage_interval_ms, each backend reports its running queries and its CPU use to the leader.
 * The leader passes the latest reports on to the other frontends through updateResourceUsage, which did nothing since
 * 3.2, so that every frontend judges with the same data. Between two reports, a frontend adds the queries it sent to a
 * backend since the last one: without them, every frontend would keep sending its queries to the backend that looked
 * idle a second ago.
 *
 * <p>The load of a backend is the larger of its running queries over replica_location_hot_running_queries_per_core
 * times its cores, and of its CPU use over replica_location_hot_cpu_permille. From 1, the backend is hot.
 */
public class BackendLoadTracker implements ReplicaLocationPreference.LoadView {
    private static final Logger LOG = LogManager.getLogger(BackendLoadTracker.class);

    // A report older than this is no load any more: the location is chosen without it.
    static final long MAX_REPORT_AGE_MS = 5000;
    // The share of its queries a hot location sends elsewhere: none at load 1, every one from load 1 + SPILL_RAMP.
    static final double SPILL_RAMP = 0.5;
    // A location takes the queries of a hot one only while its own load is below this.
    static final double SPILL_TARGET_MAX_LOAD = 0.8;
    // When no location is cool enough, a query moves to the least loaded one only if that one is this much less loaded.
    static final double LEAST_LOADED_MARGIN = 0.3;
    // How often the leader passes the latest reports on to the other frontends.
    static final long PUBLISH_INTERVAL_MS = 500;
    private static final int PUBLISH_TIMEOUT_MS = 500;
    private static final long PUBLISH_WARN_INTERVAL_MS = 60_000;

    /**
     * What the backend load did to the location of a query: nothing, because the nearest location is not hot (LOCAL)
     * or no report is recent (NO_SIGNAL); moved it to a cooler location (SPILL) or, when every location is hot, to the
     * least loaded one (LEAST_LOADED); or kept it in a hot location (HOT_KEPT), for the share that stays.
     */
    public enum Decision {
        LOCAL, SPILL, LEAST_LOADED, HOT_KEPT, NO_SIGNAL;

        public String label() {
            return name().toLowerCase();
        }
    }

    /**
     * The tier chosen for a query, and why.
     */
    public record Choice(Decision decision, int tier) {
    }

    private static class Sent {
        private final long reportMs;
        private final AtomicInteger count = new AtomicInteger();

        Sent(long reportMs) {
            this.reportMs = reportMs;
        }
    }

    private final Map<Long, Sent> sentSinceReport = new ConcurrentHashMap<>();
    private final Map<Long, TResourceUsage> toPublish = new ConcurrentHashMap<>();
    private final Map<String, LongCounterMetric> decisionCounters = new ConcurrentHashMap<>();
    private final Map<Long, Boolean> gauges = new ConcurrentHashMap<>();
    private final Map<String, Long> lastPublishWarnMs = new ConcurrentHashMap<>();
    private volatile ScheduledExecutorService publisher;

    /**
     * Chooses the tier of a query from the load of every tier, nearest first.
     *
     * <ul>
     * <li>The nearest tier keeps the query while it is not hot, or when its load is unknown.</li>
     * <li>A hot nearest tier sends a share of its queries to the nearest complete tier whose load is below
     * SPILL_TARGET_MAX_LOAD: none at load 1, every one from load 1 + SPILL_RAMP. The share grows with the overload, so
     * that the frontends, which decide without each other, move a part of the load and not all of it at once.</li>
     * <li>When no complete tier is cool enough, the least loaded complete tier takes a share of the queries in
     * proportion to the difference, if its load is LEAST_LOADED_MARGIN below.</li>
     * </ul>
     *
     * @param nearest   the tier the locations alone chose
     * @param tierLoads the load of the least loaded available backend of every tier, NaN when unknown
     * @param complete  whether every tier has an available replica of every tablet of the query
     * @param random    uniform in [0, 1)
     */
    @VisibleForTesting
    static Choice choose(int nearest, double[] tierLoads, boolean[] complete, double random) {
        double local = tierLoads[nearest];
        if (Double.isNaN(local)) {
            return new Choice(Decision.NO_SIGNAL, nearest);
        }
        if (local < 1) {
            return new Choice(Decision.LOCAL, nearest);
        }
        for (int tier = 0; tier < tierLoads.length; tier++) {
            // An unknown load is NaN, never below the limit: such a tier takes nothing.
            if (tier != nearest && complete[tier] && tierLoads[tier] < SPILL_TARGET_MAX_LOAD) {
                boolean moves = random < Math.min(1, (local - 1) / SPILL_RAMP);
                return moves ? new Choice(Decision.SPILL, tier) : new Choice(Decision.HOT_KEPT, nearest);
            }
        }
        int least = -1;
        for (int tier = 0; tier < tierLoads.length; tier++) {
            if (tier != nearest && complete[tier] && !Double.isNaN(tierLoads[tier]) &&
                    (least < 0 || tierLoads[tier] < tierLoads[least])) {
                least = tier;
            }
        }
        if (least >= 0 && tierLoads[least] < local * (1 - LEAST_LOADED_MARGIN) &&
                random < (local - tierLoads[least]) / local) {
            return new Choice(Decision.LEAST_LOADED, least);
        }
        return new Choice(Decision.HOT_KEPT, nearest);
    }

    /**
     * @return the load of a backend from its last report and the queries sent to it since, NaN without a report from
     * the last MAX_REPORT_AGE_MS
     */
    @VisibleForTesting
    static double load(ComputeNode node, int sentSinceReport, long nowMs) {
        long reportMs = node.getLastUpdateResourceUsageMs();
        if (reportMs <= 0 || nowMs - reportMs > MAX_REPORT_AGE_MS) {
            return Double.NaN;
        }
        double load = 0;
        double perCore = Config.replica_location_hot_running_queries_per_core;
        if (perCore > 0) {
            load = (node.getNumRunningQueries() + sentSinceReport) / (perCore * Math.max(1, node.getCpuCores()));
        }
        int cpuPermille = Config.replica_location_hot_cpu_permille;
        if (cpuPermille > 0) {
            load = Math.max(load, node.getCpuUsedPermille() / (double) cpuPermille);
        }
        return load;
    }

    private static ComputeNode node(long backendId) {
        return GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackendOrComputeNode(backendId);
    }

    private int sentSinceReport(long backendId, long reportMs) {
        Sent sent = sentSinceReport.get(backendId);
        return sent != null && sent.reportMs == reportMs ? sent.count.get() : 0;
    }

    @Override
    public double loadOf(long backendId) {
        ComputeNode node = node(backendId);
        if (node == null) {
            return Double.NaN;
        }
        return load(node, sentSinceReport(backendId, node.getLastUpdateResourceUsageMs()), System.currentTimeMillis());
    }

    @Override
    public void noteSent(Collection<Long> backendIds) {
        for (long backendId : backendIds) {
            ComputeNode node = node(backendId);
            if (node == null) {
                continue;
            }
            long reportMs = node.getLastUpdateResourceUsageMs();
            sentSinceReport.compute(backendId,
                            (id, sent) -> sent == null || sent.reportMs != reportMs ? new Sent(reportMs) : sent)
                    .count.incrementAndGet();
        }
    }

    /**
     * Counts a query in replica_location_load_decisions, by decision, by whether the load applied it, and by the
     * location the query had and the one the load gave it.
     */
    @Override
    public void count(Decision decision, boolean applied, String from, String to) {
        if (!MetricRepo.hasInit) {
            return;
        }
        String key = decision.label() + '|' + applied + '|' + from + '|' + to;
        decisionCounters.computeIfAbsent(key, k -> {
            LongCounterMetric counter = new LongCounterMetric("replica_location_load_decisions", MetricUnit.REQUESTS,
                    "queries with prefer_replica_location, by what the backend load did to their location");
            counter.addLabel(new MetricLabel("decision", decision.label()))
                    .addLabel(new MetricLabel("applied", String.valueOf(applied)))
                    .addLabel(new MetricLabel("from", from))
                    .addLabel(new MetricLabel("to", to));
            MetricRepo.addMetric(counter);
            return counter;
        }).increase(1L);
    }

    /**
     * Exports the load this frontend sees for a backend: backend_load, and what it comes from.
     */
    public void registerGauges(ComputeNode backend) {
        if (!MetricRepo.hasInit || gauges.putIfAbsent(backend.getId(), true) != null) {
            return;
        }
        long id = backend.getId();
        String host = backend.getHost();
        addGauge(id, host, "backend_load", MetricUnit.NOUNIT,
                "load of the backend for prefer_replica_location, hot from 1", () -> loadOf(id));
        addGauge(id, host, "backend_running_queries", MetricUnit.NOUNIT,
                "queries running on the backend at its last report, plus those this frontend sent it since", () -> {
                    ComputeNode node = node(id);
                    return node == null ? Double.NaN :
                            node.getNumRunningQueries() + sentSinceReport(id, node.getLastUpdateResourceUsageMs());
                });
        addGauge(id, host, "backend_cpu_used_permille", MetricUnit.NOUNIT,
                "CPU use of the backend at its last report, in permille of its cores", () -> {
                    ComputeNode node = node(id);
                    return node == null ? Double.NaN : node.getCpuUsedPermille();
                });
        addGauge(id, host, "backend_load_report_age_ms", MetricUnit.MILLISECONDS,
                "age of the last resource usage report of the backend on this frontend", () -> {
                    ComputeNode node = node(id);
                    return node == null || node.getLastUpdateResourceUsageMs() <= 0 ? Double.NaN :
                            System.currentTimeMillis() - node.getLastUpdateResourceUsageMs();
                });
    }

    private static void addGauge(long backendId, String host, String name, MetricUnit unit, String description,
                                 DoubleSupplier value) {
        GaugeMetric<Double> gauge = new GaugeMetric<>(name, unit, description) {
            @Override
            public Double getValue() {
                return value.getAsDouble();
            }
        };
        gauge.addLabel(new MetricLabel("backend_id", String.valueOf(backendId))).addLabel(new MetricLabel("host", host));
        MetricRepo.addMetric(gauge);
    }

    /**
     * On the leader: keeps the latest report of a backend, which it passes on to the other frontends every
     * PUBLISH_INTERVAL_MS.
     */
    public void publish(long backendId, TResourceUsage usage) {
        TResourceUsage copy = new TResourceUsage();
        copy.setNum_running_queries(usage.getNum_running_queries());
        copy.setMem_used_bytes(usage.getMem_used_bytes());
        copy.setCpu_used_permille(usage.getCpu_used_permille());
        toPublish.put(backendId, copy);
        if (publisher == null) {
            synchronized (this) {
                if (publisher == null) {
                    ScheduledExecutorService executor =
                            ThreadPoolManager.newDaemonScheduledThreadPool(1, "backend-load-publisher", true);
                    executor.scheduleWithFixedDelay(this::publishToFrontends, PUBLISH_INTERVAL_MS, PUBLISH_INTERVAL_MS,
                            TimeUnit.MILLISECONDS);
                    publisher = executor;
                }
            }
        }
    }

    private void publishToFrontends() {
        try {
            if (toPublish.isEmpty() || !GlobalStateMgr.getCurrentState().isLeader()) {
                return;
            }
            Map<Long, TResourceUsage> usages = new HashMap<>();
            for (Long backendId : List.copyOf(toPublish.keySet())) {
                TResourceUsage usage = toPublish.remove(backendId);
                if (usage != null) {
                    usages.put(backendId, usage);
                }
            }
            String self = GlobalStateMgr.getCurrentState().getNodeMgr().getSelfNode().first;
            for (Frontend frontend : GlobalStateMgr.getCurrentState().getNodeMgr().getFrontends(null)) {
                if (frontend.isAlive() && !frontend.getHost().equals(self)) {
                    publishTo(frontend, usages);
                }
            }
        } catch (Throwable e) {
            // A failure must not stop the schedule.
            LOG.warn("passing the backend loads on to the other frontends failed", e);
        }
    }

    private void publishTo(Frontend frontend, Map<Long, TResourceUsage> usages) {
        TNetworkAddress address = new TNetworkAddress(frontend.getHost(), frontend.getRpcPort());
        try {
            for (Map.Entry<Long, TResourceUsage> entry : usages.entrySet()) {
                TUpdateResourceUsageRequest request = new TUpdateResourceUsageRequest();
                request.setBackend_id(entry.getKey());
                request.setResource_usage(entry.getValue());
                ThriftRPCRequestExecutor.call(ThriftConnectionPool.frontendPool, address, PUBLISH_TIMEOUT_MS,
                        client -> client.updateResourceUsage(request));
            }
        } catch (Exception e) {
            long now = System.currentTimeMillis();
            Long last = lastPublishWarnMs.get(frontend.getHost());
            if (last == null || now - last > PUBLISH_WARN_INTERVAL_MS) {
                lastPublishWarnMs.put(frontend.getHost(), now);
                LOG.warn("passing the backend loads on to frontend {} failed: {}", frontend.getHost(), e.getMessage());
            }
        }
    }

    /**
     * On the other frontends: takes the report of a backend that the leader passed on. The leader keeps its own.
     */
    public void applyPublished(long backendId, TResourceUsage usage) {
        if (GlobalStateMgr.getCurrentState().isLeader()) {
            return;
        }
        ComputeNode node = node(backendId);
        if (node != null) {
            node.updateResourceUsage(usage.getNum_running_queries(), usage.getMem_used_bytes(), usage.getCpu_used_permille());
        }
    }
}
