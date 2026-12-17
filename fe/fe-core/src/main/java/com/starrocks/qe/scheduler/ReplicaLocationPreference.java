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
import com.google.common.collect.Multimap;
import com.starrocks.clone.TabletChecker;
import com.starrocks.common.Config;
import com.starrocks.common.Pair;
import com.starrocks.common.util.PropertyAnalyzer;
import com.starrocks.metric.MetricRepo;
import com.starrocks.qe.ConnectContext;
import com.starrocks.qe.SessionVariable;
import com.starrocks.qe.scheduler.BackendLatencyProber.LocationTier;
import com.starrocks.qe.scheduler.BackendLoadTracker.Choice;
import com.starrocks.qe.scheduler.BackendLoadTracker.Decision;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.server.RunMode;
import com.starrocks.system.Backend;
import com.starrocks.thrift.TScanRangeLocation;
import com.starrocks.thrift.TScanRangeLocations;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ThreadLocalRandom;
import java.util.function.Predicate;
import java.util.function.ToLongFunction;
import java.util.stream.Collectors;

/**
 * The locations preferred for the backends of a query, as ordered tiers: the session variable prefer_replica_location
 * lists them nearest first, or "auto" orders the backend locations by the round trip measured by
 * {@link BackendLatencyProber}. Before the backends are picked, {@link #prepare} chooses one tier for the whole query,
 * the nearest one that has an available replica of at least one tablet. The scans read the replicas in that tier and
 * the gather fragment runs there, so that the fragments exchange data inside one location; a tablet without a replica
 * there is read from the next tiers in order, then from any backend. Only when the scans are expected to return many
 * rows from such tablets does the query move to the nearest tier that has every tablet.
 *
 * <p>The tier also follows the load of the backends, as {@link BackendLoadTracker} sees it: a share of the queries of a
 * hot tier moves to a cooler tier that has every tablet, and inside a tier the hot backends read nothing that a backend
 * that is not hot has, when replica_location_load_balance is true. Otherwise the load only counts what it would have
 * changed, and the backends keep the order of the locations alone.
 */
public class ReplicaLocationPreference {
    // The name of a tier that matches no backend.
    static final String NO_BACKEND = "none";

    private final List<String> tierNames;
    private final List<Set<Long>> tiers;
    private final LoadView loadView;
    private int chosenTier = 0;
    private int tabletCount = 0;
    private int coveredCount = 0;
    private Decision loadDecision = null;
    private Map<Long, Double> backendLoads = Map.of();

    /**
     * The scan ranges of one scan node and the rows that the optimizer expects it to return, negative when unknown.
     */
    public record Scan(List<TScanRangeLocations> ranges, long estimatedRows) {
    }

    /**
     * The backend load that the tier choice reads, and where it counts its decisions.
     */
    public interface LoadView {
        LoadView NONE = backendId -> Double.NaN;

        /**
         * @return the load of the backend, hot from 1, NaN when unknown
         */
        double loadOf(long backendId);

        default void count(Decision decision, boolean applied, String from, String to) {
        }
    }

    @VisibleForTesting
    ReplicaLocationPreference(List<String> tierNames, List<Set<Long>> tiers) {
        this(tierNames, tiers, LoadView.NONE);
    }

    @VisibleForTesting
    ReplicaLocationPreference(List<String> tierNames, List<Set<Long>> tiers, LoadView loadView) {
        this.tierNames = tierNames;
        this.tiers = tiers;
        this.loadView = loadView;
    }

    /**
     * @return null when the session prefers no location, in shared-data mode where compute nodes have no location, or
     * in auto mode before any backend is measured
     */
    public static ReplicaLocationPreference of(ConnectContext context) {
        if (context == null || RunMode.isSharedDataMode()) {
            return null;
        }
        SessionVariable sessionVariable = context.getSessionVariable();
        LoadView loadView = GlobalStateMgr.getCurrentState().getBackendLoadTracker();
        if (sessionVariable.isPreferReplicaLocationAuto()) {
            List<LocationTier> measured = GlobalStateMgr.getCurrentState().getBackendLatencyProber().getTiers();
            if (measured.isEmpty() || Double.isNaN(measured.get(0).rttMs)) {
                return null;
            }
            return new ReplicaLocationPreference(
                    measured.stream().map(tier -> tier.location).collect(Collectors.toList()),
                    measured.stream().map(tier -> tier.backendIds).collect(Collectors.toList()), loadView);
        }
        List<String> locations = sessionVariable.getPreferReplicaLocationTiers();
        if (locations == null) {
            return null;
        }
        List<Backend> backends = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackends();
        List<String> names = new ArrayList<>();
        List<Set<Long>> tiers = new ArrayList<>();
        for (String location : locations) {
            Multimap<String, String> required = PropertyAnalyzer.analyzeLocationStringToMap(location);
            List<Backend> matched = backends.stream()
                    .filter(backend -> TabletChecker.isLocationMatch(required, backend.getSingleLevelLocationKV()))
                    .collect(Collectors.toList());
            names.add(locationsOf(matched));
            tiers.add(matched.stream().map(Backend::getId).collect(Collectors.toCollection(LinkedHashSet::new)));
        }
        return new ReplicaLocationPreference(names, tiers, loadView);
    }

    /**
     * @return the name of a tier: the locations of its backends, sorted, or NO_BACKEND. A tier is named by the backends
     * it has, whatever the session wrote, so that the metrics have as many names as the cluster has locations.
     */
    @VisibleForTesting
    static String locationsOf(Collection<Backend> backends) {
        if (backends.isEmpty()) {
            return NO_BACKEND;
        }
        return backends.stream().map(backend -> {
            Pair<String, String> location = backend.getSingleLevelLocationKV();
            return location == null ? BackendLatencyProber.NO_LOCATION : location.first + ":" + location.second;
        }).distinct().sorted().collect(Collectors.joining(","));
    }

    /**
     * Choose the tier of the query from the replicas of its tablets: the nearest tier with an available replica of at
     * least one tablet. The tablets that it misses are read from the next tiers, which costs fewer round trips to a far
     * location than running the whole query there. When the scans are expected to return more than
     * prefer_replica_location_split_max_rows rows from those tablets, the query moves instead to the nearest tier with
     * an available replica of every tablet, if there is one, so that these rows do not cross locations.
     */
    public void prepare(Collection<Scan> scans, Predicate<Long> isAvailable) {
        backendLoads = snapshotLoads();
        int total = 0;
        int[] covered = new int[tiers.size()];
        // The load of every tier for the query: of the most loaded of the backends that would read its tablets there,
        // the least loaded available replica of each tablet. NaN when one of them has no known load.
        double[] tierLoads = new double[tiers.size()];
        for (Scan scan : scans) {
            for (TScanRangeLocations range : scan.ranges()) {
                total++;
                for (int tier = 0; tier < tiers.size(); tier++) {
                    boolean found = false;
                    double least = Double.NaN;
                    for (TScanRangeLocation location : range.getLocations()) {
                        long backendId = location.getBackend_id();
                        if (tiers.get(tier).contains(backendId) && isAvailable.test(backendId)) {
                            found = true;
                            double load = backendLoads.getOrDefault(backendId, Double.NaN);
                            if (!Double.isNaN(load) && (Double.isNaN(least) || load < least)) {
                                least = load;
                            }
                        }
                    }
                    if (found) {
                        covered[tier]++;
                        tierLoads[tier] = Double.isNaN(least) ? Double.NaN : Math.max(tierLoads[tier], least);
                    }
                }
            }
        }
        for (int tier = 0; tier < tiers.size(); tier++) {
            if (covered[tier] == 0) {
                tierLoads[tier] = Double.NaN;
            }
        }
        chosenTier = 0;
        for (int tier = 0; tier < tiers.size(); tier++) {
            if (covered[tier] > 0) {
                chosenTier = tier;
                break;
            }
        }
        if (!tiers.isEmpty() && covered[chosenTier] < total &&
                missingRows(scans, chosenTier, isAvailable) > Config.prefer_replica_location_split_max_rows) {
            for (int tier = chosenTier + 1; tier < tiers.size(); tier++) {
                if (covered[tier] == total) {
                    chosenTier = tier;
                    break;
                }
            }
        }
        if (total > 0 && tiers.size() > 1) {
            chooseByLoad(covered, total, tierLoads);
        }
        tabletCount = total;
        coveredCount = tiers.isEmpty() ? 0 : covered[chosenTier];
        if (MetricRepo.hasInit && total > 0) {
            (chosenTier == 0 ? MetricRepo.COUNTER_REPLICA_LOCATION_FIRST_TIER : MetricRepo.COUNTER_REPLICA_LOCATION_LATER_TIER)
                    .increase(1L);
            if (isSplit()) {
                MetricRepo.COUNTER_REPLICA_LOCATION_SPLIT.increase(1L);
            }
        }
    }

    private Map<Long, Double> snapshotLoads() {
        Map<Long, Double> loads = new HashMap<>();
        for (Set<Long> tier : tiers) {
            for (long backendId : tier) {
                loads.put(backendId, loadView.loadOf(backendId));
            }
        }
        return loads;
    }

    /**
     * Lets the load of the backends move the query out of a hot tier when replica_location_load_balance is true;
     * counts in either case what the load did, or would have done.
     */
    private void chooseByLoad(int[] covered, int total, double[] tierLoads) {
        boolean[] complete = new boolean[tiers.size()];
        for (int tier = 0; tier < tiers.size(); tier++) {
            complete[tier] = covered[tier] == total;
        }
        Choice choice =
                BackendLoadTracker.choose(chosenTier, tierLoads, complete, ThreadLocalRandom.current().nextDouble());
        boolean applied = Config.replica_location_load_balance;
        loadDecision = choice.decision();
        loadView.count(choice.decision(), applied, tierNames.get(chosenTier), tierNames.get(choice.tier()));
        if (applied) {
            chosenTier = choice.tier();
        }
    }

    /**
     * @return the load of a backend when the query was prepared, the unknown ones last
     */
    private double sortableLoad(long backendId) {
        double load = backendLoads.getOrDefault(backendId, Double.NaN);
        return Double.isNaN(load) ? Double.POSITIVE_INFINITY : load;
    }

    private boolean isCovered(TScanRangeLocations range, int tier, Predicate<Long> isAvailable) {
        for (TScanRangeLocation location : range.getLocations()) {
            if (tiers.get(tier).contains(location.getBackend_id()) && isAvailable.test(location.getBackend_id())) {
                return true;
            }
        }
        return false;
    }

    /**
     * @return the rows that the scans are expected to return from the tablets without an available replica in a tier:
     * the estimate of each scan, in proportion to its tablets outside the tier
     */
    private double missingRows(Collection<Scan> scans, int tier, Predicate<Long> isAvailable) {
        double rows = 0;
        for (Scan scan : scans) {
            if (scan.estimatedRows() <= 0 || scan.ranges().isEmpty()) {
                continue;
            }
            long missing = scan.ranges().stream().filter(range -> !isCovered(range, tier, isAvailable)).count();
            rows += (double) scan.estimatedRows() * missing / scan.ranges().size();
        }
        return rows;
    }

    public String getChosenTierName() {
        return tierNames.isEmpty() ? "" : tierNames.get(chosenTier);
    }

    /**
     * @return whether some tablets have no available replica in the chosen tier, so that the query spans locations
     */
    public boolean isSplit() {
        return coveredCount < tabletCount;
    }

    /**
     * The order in which a tablet is read: the chosen tier, then the other tiers nearest first, then the backends
     * outside every tier.
     */
    private int rank(long backendId) {
        for (int tier = 0; tier < tiers.size(); tier++) {
            if (tiers.get(tier).contains(backendId)) {
                return tier == chosenTier ? -1 : tier;
            }
        }
        return tiers.size();
    }

    private <T> List<T> bestRanked(Collection<T> candidates, ToLongFunction<T> backendId, Predicate<Long> isAvailable) {
        int bestRank = Integer.MAX_VALUE;
        List<T> best = new ArrayList<>();
        for (T candidate : candidates) {
            long id = backendId.applyAsLong(candidate);
            if (!isAvailable.test(id)) {
                continue;
            }
            int rank = rank(id);
            if (rank < bestRank) {
                bestRank = rank;
                best.clear();
            }
            if (rank == bestRank) {
                best.add(candidate);
            }
        }
        // With replica_location_load_balance, a hot backend reads the tablet only when every backend of the tier that has it
        // is hot, so that the backend selector, which spreads the tablets of a query over the candidates, keeps them off
        // it; the least loaded first, as the selector takes the first of equally used ones. Without it, the candidates
        // keep the order of the locations alone.
        if (best.size() > 1 && Config.replica_location_load_balance) {
            List<T> notHot = best.stream().filter(candidate -> sortableLoad(backendId.applyAsLong(candidate)) < 1)
                    .collect(Collectors.toList());
            if (!notHot.isEmpty()) {
                best = notHot;
            }
            best.sort(Comparator.comparingDouble(candidate -> sortableLoad(backendId.applyAsLong(candidate))));
        }
        return best;
    }

    /**
     * @return the given backends that are available, in the best tier among them, or all of them when none is
     * available, so that the caller reports the failure
     */
    public List<Long> preferBackends(Collection<Long> backendIds, Predicate<Long> isAvailable) {
        List<Long> best = bestRanked(backendIds, Long::longValue, isAvailable);
        return best.isEmpty() ? List.copyOf(backendIds) : best;
    }

    /**
     * @return the locations of a scan range whose backend is available, in the best tier among them, or all of them
     * when none is available
     */
    public List<TScanRangeLocation> preferLocations(List<TScanRangeLocation> all, Predicate<Long> isAvailable) {
        List<TScanRangeLocation> best = bestRanked(all, TScanRangeLocation::getBackend_id, isAvailable);
        return best.isEmpty() ? all : best;
    }

    public List<TScanRangeLocation> preferLocations(List<TScanRangeLocation> all, WorkerProvider workerProvider) {
        return preferLocations(all, workerProvider::isDataNodeAvailable);
    }

    /**
     * @return a worker in a tier, the best one first among the given workers, then among all the available workers;
     * empty when none is in a tier
     */
    public OptionalLong pickWorker(Collection<Long> workerIds, WorkerProvider workerProvider, Random random) {
        List<Long> candidates = bestRanked(new LinkedHashSet<>(workerIds), Long::longValue, id -> rank(id) < tiers.size());
        if (candidates.isEmpty()) {
            candidates = bestRanked(workerProvider.getAllAvailableNodes(), Long::longValue, id -> rank(id) < tiers.size());
        }
        if (candidates.isEmpty()) {
            return OptionalLong.empty();
        }
        return OptionalLong.of(candidates.get(random.nextInt(candidates.size())));
    }

    /**
     * @return what the backend load did to the tier of the query, null before prepare or with a single tier
     */
    public Decision getLoadDecision() {
        return loadDecision;
    }

    @Override
    public String toString() {
        return "tiers=" + tierNames + " chosen=" + getChosenTierName() + " covered=" + coveredCount + "/" + tabletCount +
                (loadDecision == null ? "" : " load=" + loadDecision.label());
    }
}
