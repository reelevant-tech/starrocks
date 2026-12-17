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
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.system.ComputeNode;
import com.starrocks.system.Frontend;
import com.starrocks.thrift.FrontendService;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TResourceUsage;
import com.starrocks.thrift.TUpdateResourceUsageRequest;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.function.DoubleSupplier;
import java.util.function.LongFunction;
import java.util.function.LongSupplier;

/**
 * The load of the backends as this frontend sees it, for the load-aware location choice of prefer_replica_location.
 *
 * <p>Every report_resource_usage_interval_ms, each backend reports its running queries and its CPU use to the leader.
 * The leader passes the latest reports on to the other frontends through updateResourceUsage, which did nothing since
 * 3.2, with their age, so that every frontend judges with the same data. This class keeps the reports itself and not in
 * ComputeNode: the query queue and MemoryAdmissionGate read the usage there, and a follower must keep seeing no fresh
 * report, as without this class. To a report, a frontend adds how its own queries in flight on the backend changed
 * since the backend took it: the queries it sent since, which the report cannot count, minus those whose execution
 * ended since, which it may still count. Without the first, every frontend would keep sending its queries to the
 * backend that looked idle a second ago; without the second, a frontend that sends a backend its queries would count
 * them twice, in the report and on its own.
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
    // The frontends that receive the reports at once, each one with at most one sending in progress.
    private static final int MAX_PUBLISH_THREADS = 16;
    // replica_location_load_decisions keeps this many label sets at most; the next ones count with from and to "other".
    static final int MAX_DECISION_COUNTERS = 256;
    static final String OTHER_LOCATION = "other";
    // The changes of the queries in flight are counted by the slice of time they happen in, and by millisecond inside it.
    static final int SLICE_MS = 100;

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

    /**
     * The last report of a backend that this frontend holds, and when the backend took it, on the clock of this
     * frontend.
     */
    record Usage(int runningQueries, int cpuUsedPermille, long reportMs) {
    }

    /**
     * How the queries in flight from this frontend on a backend changed in one SLICE_MS of time: the queries that
     * started minus those whose execution ended, in all and by millisecond.
     */
    private static final class Slice {
        private final AtomicInteger total = new AtomicInteger();
        private final AtomicIntegerArray byMs = new AtomicIntegerArray(SLICE_MS);

        void change(int ms, int delta) {
            byMs.addAndGet(ms, delta);
            total.addAndGet(delta);
        }
    }

    /**
     * A query counted on the backends it runs on until its execution ends.
     */
    public static final class Inflight {
        private final BackendLoadTracker tracker;
        private final List<Long> backendIds;
        private final AtomicBoolean released = new AtomicBoolean();

        private Inflight(BackendLoadTracker tracker, List<Long> backendIds) {
            this.tracker = tracker;
            this.backendIds = backendIds;
        }

        /**
         * The execution of the query ended: it no longer counts. Only the first call counts.
         */
        public void release() {
            if (released.compareAndSet(false, true)) {
                tracker.change(backendIds, -1);
            }
        }
    }

    /**
     * A report of a backend on the leader, and when the leader received it.
     */
    record Report(TResourceUsage usage, long receivedMs) {
    }

    private final LongFunction<ComputeNode> nodes;
    private final LongSupplier clock;
    private final Map<Long, Usage> usages = new ConcurrentHashMap<>();
    // Per backend, how the queries in flight from this frontend changed, by the slice of time of each change.
    private final Map<Long, ConcurrentSkipListMap<Long, Slice>> changesBySlice = new ConcurrentHashMap<>();
    private final Map<Long, Report> toPublish = new ConcurrentHashMap<>();
    private final Map<String, LongCounterMetric> decisionCounters = new ConcurrentHashMap<>();
    private final Map<Long, Boolean> gauges = new ConcurrentHashMap<>();
    private final Map<String, AtomicBoolean> publishing = new ConcurrentHashMap<>();
    private final Map<String, Long> lastPublishWarnMs = new ConcurrentHashMap<>();
    private volatile ScheduledExecutorService publisher;
    private volatile ExecutorService senders;

    public BackendLoadTracker() {
        this(backendId -> GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo()
                .getBackendOrComputeNode(backendId), System::currentTimeMillis);
    }

    @VisibleForTesting
    BackendLoadTracker(LongFunction<ComputeNode> nodes, LongSupplier clock) {
        this.nodes = nodes;
        this.clock = clock;
    }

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
     * @param tierLoads the load of every tier for the query: of the most loaded of the backends that would read its
     *                  tablets there, NaN when unknown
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
     * @return the load of a backend from its last report and how the queries in flight from this frontend changed
     * since it was taken, NaN without a report from the last MAX_REPORT_AGE_MS
     */
    @VisibleForTesting
    static double load(Usage usage, int cores, int changeSinceReport, long nowMs) {
        if (usage == null || nowMs - usage.reportMs() > MAX_REPORT_AGE_MS) {
            return Double.NaN;
        }
        double load = 0;
        double perCore = Config.replica_location_hot_running_queries_per_core;
        if (perCore > 0) {
            load = running(usage, changeSinceReport) / (perCore * Math.max(1, cores));
        }
        int cpuPermille = Config.replica_location_hot_cpu_permille;
        if (cpuPermille > 0) {
            load = Math.max(load, usage.cpuUsedPermille() / (double) cpuPermille);
        }
        return load;
    }

    private static int running(Usage usage, int changeSinceReport) {
        return Math.max(0, usage.runningQueries() + changeSinceReport);
    }

    /**
     * @return how the queries in flight from this frontend on a backend changed since a report was taken: the queries
     * that started from the millisecond of the report on, minus those whose execution ended from it on. The backend
     * takes its report at any instant of that millisecond, so that its starts and its ends count alike: the error has
     * no bias, whichever of them the report holds.
     */
    private int changeSince(long backendId, long reportMs) {
        ConcurrentSkipListMap<Long, Slice> bySlice = changesBySlice.get(backendId);
        if (bySlice == null) {
            return 0;
        }
        long first = reportMs / SLICE_MS;
        int change = 0;
        Slice cut = bySlice.get(first);
        if (cut != null) {
            for (int ms = (int) (reportMs % SLICE_MS); ms < SLICE_MS; ms++) {
                change += cut.byMs.get(ms);
            }
        }
        for (Slice later : bySlice.tailMap(first, false).values()) {
            change += later.total.get();
        }
        return change;
    }

    @Override
    public double loadOf(long backendId) {
        ComputeNode node = nodes.apply(backendId);
        Usage usage = usages.get(backendId);
        if (node == null || usage == null) {
            return Double.NaN;
        }
        return load(usage, node.getCpuCores(), changeSince(backendId, usage.reportMs()), clock.getAsLong());
    }

    /**
     * Counts a query on the backends it runs on until its execution ends.
     *
     * @return what to release when the execution ends
     */
    public Inflight track(Collection<Long> backendIds) {
        List<Long> tracked = new ArrayList<>();
        for (long backendId : new HashSet<>(backendIds)) {
            if (nodes.apply(backendId) != null) {
                tracked.add(backendId);
            }
        }
        change(tracked, 1);
        return new Inflight(this, tracked);
    }

    private void change(List<Long> backendIds, int delta) {
        long now = clock.getAsLong();
        long slice = now / SLICE_MS;
        for (long backendId : backendIds) {
            ConcurrentSkipListMap<Long, Slice> bySlice =
                    changesBySlice.computeIfAbsent(backendId, id -> new ConcurrentSkipListMap<>());
            // A report recent enough to count was taken after the changes of the older slices: it counts them.
            bySlice.headMap(slice - MAX_REPORT_AGE_MS / SLICE_MS - 1).clear();
            bySlice.computeIfAbsent(slice, s -> new Slice()).change((int) (now % SLICE_MS), delta);
        }
    }

    /**
     * {@link #track} on the tracker of this frontend.
     *
     * @return null without a tracker
     */
    public static Inflight trackQuery(Collection<Long> backendIds) {
        BackendLoadTracker tracker = GlobalStateMgr.getCurrentState().getBackendLoadTracker();
        return tracker == null || backendIds.isEmpty() ? null : tracker.track(backendIds);
    }

    /**
     * Counts a query in replica_location_load_decisions, by decision, by whether the load applied it, and by the
     * location the query had and the one the load gave it.
     */
    @Override
    public void count(Decision decision, boolean applied, String from, String to) {
        if (MetricRepo.hasInit) {
            decisionCounter(decision, applied, from, to).increase(1L);
        }
    }

    /**
     * @return the counter of a decision; past MAX_DECISION_COUNTERS label sets, the one of the decision with from and to
     * OTHER_LOCATION, so that the locations of the sessions cannot add counters without end
     */
    @VisibleForTesting
    LongCounterMetric decisionCounter(Decision decision, boolean applied, String from, String to) {
        LongCounterMetric counter = decisionCounters.get(decisionKey(decision, applied, from, to));
        if (counter != null) {
            return counter;
        }
        boolean full = decisionCounters.size() >= MAX_DECISION_COUNTERS;
        String fromLabel = full ? OTHER_LOCATION : from;
        String toLabel = full ? OTHER_LOCATION : to;
        return decisionCounters.computeIfAbsent(decisionKey(decision, applied, fromLabel, toLabel), key -> {
            LongCounterMetric created = new LongCounterMetric("replica_location_load_decisions", MetricUnit.REQUESTS,
                    "queries with prefer_replica_location, by what the backend load did to their location");
            created.addLabel(new MetricLabel("decision", decision.label()))
                    .addLabel(new MetricLabel("applied", String.valueOf(applied)))
                    .addLabel(new MetricLabel("from", fromLabel))
                    .addLabel(new MetricLabel("to", toLabel));
            if (MetricRepo.hasInit) {
                MetricRepo.addMetric(created);
            }
            return created;
        });
    }

    private static String decisionKey(Decision decision, boolean applied, String from, String to) {
        return decision.label() + '|' + applied + '|' + from + '|' + to;
    }

    @VisibleForTesting
    int decisionCounterCount() {
        return decisionCounters.size();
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
                "load of the backend for prefer_replica_location, hot from 1, -1 without a recent report",
                () -> gaugeValues(id)[0]);
        addGauge(id, host, "backend_running_queries", MetricUnit.NOUNIT,
                "queries running on the backend at its last report, plus the change of those in flight from this frontend since",
                () -> gaugeValues(id)[1]);
        addGauge(id, host, "backend_cpu_used_permille", MetricUnit.NOUNIT,
                "CPU use of the backend at its last report, in permille of its cores", () -> gaugeValues(id)[2]);
        addGauge(id, host, "backend_load_report_age_ms", MetricUnit.MILLISECONDS,
                "age of the last resource usage report of the backend on this frontend, -1 without any",
                () -> gaugeValues(id)[3]);
    }

    /**
     * @return the load of a backend, its running queries, its CPU use and the age of its report, -1 for what is unknown
     * or when the backend is gone: NaN is no number in the JSON of the metrics
     */
    @VisibleForTesting
    double[] gaugeValues(long backendId) {
        Usage usage = nodes.apply(backendId) == null ? null : usages.get(backendId);
        if (usage == null) {
            return new double[] {-1, -1, -1, -1};
        }
        double load = loadOf(backendId);
        return new double[] {Double.isNaN(load) ? -1 : load, running(usage, changeSince(backendId, usage.reportMs())),
                usage.cpuUsedPermille(), clock.getAsLong() - usage.reportMs()};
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
     * On the leader: takes the report of a backend, and keeps it to pass it on to the other frontends every
     * PUBLISH_INTERVAL_MS.
     */
    public void publish(long backendId, TResourceUsage usage) {
        long now = clock.getAsLong();
        take(backendId, usage, now);
        TResourceUsage copy = new TResourceUsage();
        copy.setNum_running_queries(usage.getNum_running_queries());
        copy.setMem_used_bytes(usage.getMem_used_bytes());
        copy.setCpu_used_permille(usage.getCpu_used_permille());
        toPublish.put(backendId, new Report(copy, now));
        if (publisher == null) {
            synchronized (this) {
                if (publisher == null) {
                    senders = ThreadPoolManager.newDaemonCacheThreadPool(MAX_PUBLISH_THREADS, "backend-load-sender", true);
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
            Map<Long, Report> reports = new HashMap<>();
            for (Long backendId : List.copyOf(toPublish.keySet())) {
                Report report = toPublish.remove(backendId);
                if (report != null) {
                    reports.put(backendId, report);
                }
            }
            String self = GlobalStateMgr.getCurrentState().getNodeMgr().getSelfNode().first;
            for (Frontend frontend : GlobalStateMgr.getCurrentState().getNodeMgr().getFrontends(null)) {
                if (frontend.isAlive() && !frontend.getHost().equals(self)) {
                    publishTo(new TNetworkAddress(frontend.getHost(), frontend.getRpcPort()), reports);
                }
            }
        } catch (Throwable e) {
            // A failure must not stop the schedule.
            LOG.warn("passing the backend loads on to the other frontends failed", e);
        }
    }

    /**
     * Sends the reports to a frontend on a thread of its own, so that a slow frontend delays no other one. While its
     * previous sending is in progress, a frontend skips these reports and gets the next ones.
     */
    private void publishTo(TNetworkAddress address, Map<Long, Report> reports) {
        AtomicBoolean busy = publishing.computeIfAbsent(address.getHostname() + ":" + address.getPort(),
                key -> new AtomicBoolean());
        if (busy.get()) {
            return;
        }
        senders.execute(() -> {
            if (!busy.compareAndSet(false, true)) {
                return;
            }
            try {
                for (Map.Entry<Long, Report> entry : reports.entrySet()) {
                    send(address, entry.getKey(), entry.getValue());
                }
            } catch (Exception e) {
                long now = clock.getAsLong();
                Long last = lastPublishWarnMs.get(address.getHostname());
                if (last == null || now - last > PUBLISH_WARN_INTERVAL_MS) {
                    lastPublishWarnMs.put(address.getHostname(), now);
                    LOG.warn("passing the backend loads on to frontend {} failed: {}", address.getHostname(),
                            e.getMessage());
                }
            } finally {
                busy.set(false);
            }
        });
    }

    /**
     * Passes a report on to a frontend, in one try since the next reports come soon, and without the warning that
     * ThriftRPCRequestExecutor logs for each failure: publishTo logs one a minute per frontend. The age is the one once
     * the connection is up, which a slow connection does not make younger.
     */
    private void send(TNetworkAddress address, long backendId, Report report) throws Exception {
        FrontendService.Client client = ThriftConnectionPool.frontendPool.borrowObject(address, PUBLISH_TIMEOUT_MS);
        boolean sent = false;
        try {
            TUpdateResourceUsageRequest request = request(backendId, report, clock.getAsLong());
            if (request != null) {
                client.updateResourceUsage(request);
            }
            sent = true;
        } finally {
            if (sent) {
                ThriftConnectionPool.frontendPool.returnObject(address, client);
            } else {
                ThriftConnectionPool.frontendPool.invalidateObject(address, client);
            }
        }
    }

    /**
     * @return the request that passes a report on with its age, null when it is too old to count as a load
     */
    @VisibleForTesting
    static TUpdateResourceUsageRequest request(long backendId, Report report, long nowMs) {
        long ageMs = Math.max(0, nowMs - report.receivedMs());
        if (ageMs > MAX_REPORT_AGE_MS) {
            return null;
        }
        TUpdateResourceUsageRequest request = new TUpdateResourceUsageRequest();
        request.setBackend_id(backendId);
        request.setResource_usage(report.usage());
        request.setReport_age_ms(ageMs);
        return request;
    }

    /**
     * On the other frontends: takes the report of a backend that the leader passed on, as old as it was on the leader.
     * The leader keeps its own, and a report from another address than the leader's is dropped: anything that reaches
     * the RPC port could send one.
     *
     * @param senderHost the address the request came from, null when unknown
     */
    public void applyPublished(long backendId, TResourceUsage usage, long ageMs, String senderHost) {
        GlobalStateMgr state = GlobalStateMgr.getCurrentState();
        if (state.isLeader() || !state.isReady() || !isFrom(senderHost, state.getNodeMgr().getLeaderIp())) {
            return;
        }
        take(backendId, usage, clock.getAsLong() - Math.max(0, ageMs));
    }

    /**
     * @return whether a request comes from the host of the leader, given by its address or its name
     */
    @VisibleForTesting
    static boolean isFrom(String senderHost, String leaderHost) {
        if (senderHost == null || leaderHost == null) {
            return false;
        }
        if (senderHost.equals(leaderHost)) {
            return true;
        }
        try {
            for (InetAddress address : InetAddress.getAllByName(leaderHost)) {
                if (address.getHostAddress().equals(senderHost)) {
                    return true;
                }
            }
        } catch (UnknownHostException e) {
            return false;
        }
        return false;
    }

    /**
     * Keeps the report of a backend that the backend took at reportMs, unless this frontend holds a newer one.
     *
     * @return whether it was taken
     */
    @VisibleForTesting
    boolean take(long backendId, TResourceUsage usage, long reportMs) {
        Usage given = new Usage(usage.getNum_running_queries(), usage.getCpu_used_permille(), reportMs);
        return usages.merge(backendId, given, (held, next) -> next.reportMs() > held.reportMs() ? next : held) == given;
    }
}
