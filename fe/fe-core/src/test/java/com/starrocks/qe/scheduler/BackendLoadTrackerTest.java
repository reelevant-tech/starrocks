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

import com.starrocks.common.Config;
import com.starrocks.qe.scheduler.BackendLoadTracker.Choice;
import com.starrocks.qe.scheduler.BackendLoadTracker.Decision;
import com.starrocks.qe.scheduler.BackendLoadTracker.Usage;
import com.starrocks.system.Backend;
import com.starrocks.thrift.TResourceUsage;
import com.starrocks.thrift.TUpdateResourceUsageRequest;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

/**
 * The load of a backend from its report, and the tier choice by load of {@link BackendLoadTracker}.
 */
public class BackendLoadTrackerTest {
    private static final double NAN = Double.NaN;
    private double perCore;
    private int cpuPermille;

    @BeforeEach
    public void saveConfig() {
        perCore = Config.replica_location_hot_running_queries_per_core;
        cpuPermille = Config.replica_location_hot_cpu_permille;
        Config.replica_location_hot_running_queries_per_core = 2.0;
        Config.replica_location_hot_cpu_permille = 800;
    }

    @AfterEach
    public void restoreConfig() {
        Config.replica_location_hot_running_queries_per_core = perCore;
        Config.replica_location_hot_cpu_permille = cpuPermille;
    }

    private static boolean[] complete(boolean... tiers) {
        return tiers;
    }

    private static Choice choose(int nearest, double[] loads, boolean[] complete, double random) {
        return BackendLoadTracker.choose(nearest, loads, complete, random);
    }

    @Test
    public void testNearestTierKeepsTheQueryUntilItIsHot() {
        Assertions.assertEquals(new Choice(Decision.LOCAL, 0),
                choose(0, new double[] {0.99, 0.0}, complete(true, true), 0.0));
        Assertions.assertEquals(new Choice(Decision.NO_SIGNAL, 0),
                choose(0, new double[] {NAN, 0.0}, complete(true, true), 0.0));
        // The tier that the locations chose, not the first one, is the nearest one for the load.
        Assertions.assertEquals(new Choice(Decision.LOCAL, 1),
                choose(1, new double[] {0.0, 0.5}, complete(false, true), 0.0));
    }

    @Test
    public void testHotTierSendsAShareThatGrowsWithItsLoad() {
        // At load 1.25, half of the queries move: SPILL_RAMP is 0.5.
        Assertions.assertEquals(new Choice(Decision.SPILL, 1),
                choose(0, new double[] {1.25, 0.1}, complete(true, true), 0.49));
        Assertions.assertEquals(new Choice(Decision.HOT_KEPT, 0),
                choose(0, new double[] {1.25, 0.1}, complete(true, true), 0.51));
        // At load 1, none moves; from load 1.5, all of them.
        Assertions.assertEquals(new Choice(Decision.HOT_KEPT, 0),
                choose(0, new double[] {1.0, 0.1}, complete(true, true), 0.0));
        Assertions.assertEquals(new Choice(Decision.SPILL, 1),
                choose(0, new double[] {1.6, 0.1}, complete(true, true), 0.999));
    }

    @Test
    public void testQueriesSpillToTheNearestCoolCompleteTier() {
        // Tier 1 is not cool enough, tier 2 is the nearest cool one.
        Assertions.assertEquals(new Choice(Decision.SPILL, 2),
                choose(0, new double[] {2.0, 0.9, 0.2, 0.1}, complete(true, true, true, true), 0.0));
        // Tier 2 misses a tablet, tier 3 takes the query.
        Assertions.assertEquals(new Choice(Decision.SPILL, 3),
                choose(0, new double[] {2.0, 0.9, 0.2, 0.1}, complete(true, true, false, true), 0.0));
        // A tier whose load is unknown takes nothing.
        Assertions.assertEquals(new Choice(Decision.SPILL, 2),
                choose(0, new double[] {2.0, NAN, 0.5}, complete(true, true, true), 0.0));
    }

    @Test
    public void testWithoutCoolTierTheLeastLoadedTakesAShare() {
        // Tier 1 at 1.2 is below 2.0 × (1 - 0.3): it takes (2.0 - 1.2) / 2.0 = 40 % of the queries.
        Assertions.assertEquals(new Choice(Decision.LEAST_LOADED, 1),
                choose(0, new double[] {2.0, 1.2, 1.5}, complete(true, true, true), 0.39));
        Assertions.assertEquals(new Choice(Decision.HOT_KEPT, 0),
                choose(0, new double[] {2.0, 1.2, 1.5}, complete(true, true, true), 0.41));
        // Tier 1 at 1.0 is not 30 % below 1.2: the query stays.
        Assertions.assertEquals(new Choice(Decision.HOT_KEPT, 0),
                choose(0, new double[] {1.2, 1.0}, complete(true, true), 0.0));
        // No other complete tier: the query stays.
        Assertions.assertEquals(new Choice(Decision.HOT_KEPT, 0),
                choose(0, new double[] {2.0, 0.1}, complete(true, false), 0.0));
    }

    private static Usage usage(int runningQueries, int cpuUsedPermille, long reportMs) {
        return new Usage(runningQueries, cpuUsedPermille, reportMs);
    }

    private static TResourceUsage report(int runningQueries, int cpuUsedPermille) {
        TResourceUsage usage = new TResourceUsage();
        usage.setNum_running_queries(runningQueries);
        usage.setCpu_used_permille(cpuUsedPermille);
        return usage;
    }

    @Test
    public void testLoadIsTheLargerOfRunningQueriesAndCpu() {
        long now = 100_000;
        // 16 running queries on 8 cores at 2 per core: load 1; CPU 100 of 800 is 0.125.
        Assertions.assertEquals(1.0, BackendLoadTracker.load(usage(16, 100, now), 8, 0, now), 1e-9);
        // The 8 queries this frontend sent since the report was taken and that still run count too.
        Assertions.assertEquals(1.5, BackendLoadTracker.load(usage(16, 100, now), 8, 8, now), 1e-9);
        // CPU 900 of 800, from loads and compactions, makes it hot with few queries.
        Assertions.assertEquals(1.125, BackendLoadTracker.load(usage(2, 900, now), 8, 0, now), 1e-9);
    }

    @Test
    public void testZeroThresholdIgnoresItsSignal() {
        long now = 100_000;
        Config.replica_location_hot_running_queries_per_core = 0;
        Assertions.assertEquals(0.125, BackendLoadTracker.load(usage(64, 100, now), 8, 0, now), 1e-9);
        Config.replica_location_hot_running_queries_per_core = 2.0;
        Config.replica_location_hot_cpu_permille = 0;
        Assertions.assertEquals(0.5, BackendLoadTracker.load(usage(8, 1000, now), 8, 0, now), 1e-9);
    }

    @Test
    public void testNoRecentReportIsNoLoad() {
        long reportMs = 100_000;
        Assertions.assertFalse(Double.isNaN(BackendLoadTracker.load(usage(16, 100, reportMs), 8, 0, reportMs + 5000)));
        Assertions.assertTrue(Double.isNaN(BackendLoadTracker.load(usage(16, 100, reportMs), 8, 0, reportMs + 5001)));
        Assertions.assertTrue(Double.isNaN(BackendLoadTracker.load(null, 8, 0, reportMs)));
    }

    @Test
    public void testOnlyTheQueriesStillRunningAddToTheReport() {
        long[] now = {100_000};
        Backend backend = new Backend(1L, "127.0.0.1", 9050);
        backend.setCpuCores(32);
        BackendLoadTracker tracker = new BackendLoadTracker(id -> id == 1L ? backend : null, () -> now[0]);
        Assertions.assertTrue(tracker.take(1L, report(0, 0), now[0]));
        // 250 queries one after the other: each one ends before the next, the backend runs one at most.
        for (int i = 0; i < 250; i++) {
            now[0] += 2;
            BackendLoadTracker.Inflight inflight = tracker.track(List.of(1L));
            Assertions.assertEquals(1 / 64.0, tracker.loadOf(1L), 1e-9);
            inflight.release();
        }
        Assertions.assertEquals(0.0, tracker.loadOf(1L), 1e-9);
        // 64 queries at once on 32 cores at 2 per core: load 1. A query counts once on a backend.
        List<BackendLoadTracker.Inflight> running = new ArrayList<>();
        for (int i = 0; i < 64; i++) {
            running.add(tracker.track(List.of(1L, 1L)));
        }
        Assertions.assertEquals(1.0, tracker.loadOf(1L), 1e-9);
        // A query released twice counts once.
        running.get(0).release();
        running.get(0).release();
        Assertions.assertEquals(63 / 64.0, tracker.loadOf(1L), 1e-9);
        // A report taken after they started counts the queries that still run itself: they no longer add to it, and
        // once they end, they no longer count in it.
        now[0] += 1000;
        Assertions.assertTrue(tracker.take(1L, report(63, 0), now[0]));
        Assertions.assertEquals(63 / 64.0, tracker.loadOf(1L), 1e-9);
        now[0] += 10;
        running.forEach(BackendLoadTracker.Inflight::release);
        Assertions.assertEquals(0.0, tracker.loadOf(1L), 1e-9);
    }

    @Test
    public void testASteadyStreamOfShortQueriesCountsOnce() {
        long[] now = {100_000};
        Backend backend = new Backend(1L, "127.0.0.1", 9050);
        backend.setCpuCores(32);
        BackendLoadTracker tracker = new BackendLoadTracker(id -> id == 1L ? backend : null, () -> now[0]);
        // This frontend keeps 32 queries of 20 ms in flight on the backend, which reports them at 100,010 ms.
        List<BackendLoadTracker.Inflight> running = new ArrayList<>();
        for (int i = 0; i < 32; i++) {
            running.add(tracker.track(List.of(1L)));
        }
        now[0] = 100_010;
        Assertions.assertTrue(tracker.take(1L, report(32, 0), now[0]));
        // 500 ms later the backend has run 25 rounds of them: still 32 at a time, load 0.5, and not 32 in the report
        // plus 32 started since.
        for (int round = 0; round < 25; round++) {
            now[0] += 20;
            running.forEach(BackendLoadTracker.Inflight::release);
            running.clear();
            for (int i = 0; i < 32; i++) {
                running.add(tracker.track(List.of(1L)));
            }
        }
        Assertions.assertEquals(0.5, tracker.loadOf(1L), 1e-9);
        running.forEach(BackendLoadTracker.Inflight::release);
    }

    @Test
    public void testAReportCountsNoQueryThatStartedAfterItWasTaken() {
        long[] now = {100_000};
        Backend backend = new Backend(1L, "127.0.0.1", 9050);
        backend.setCpuCores(32);
        BackendLoadTracker tracker = new BackendLoadTracker(id -> id == 1L ? backend : null, () -> now[0]);
        Assertions.assertTrue(tracker.take(1L, report(0, 0), now[0]));
        // 32 queries start 200 ms after that report.
        now[0] += 200;
        List<BackendLoadTracker.Inflight> running = new ArrayList<>();
        for (int i = 0; i < 32; i++) {
            running.add(tracker.track(List.of(1L)));
        }
        // 500 ms later comes a report that the backend took 100 ms before they started, through the leader: they
        // still add to it.
        now[0] += 500;
        Assertions.assertTrue(tracker.take(1L, report(0, 0), now[0] - 600));
        Assertions.assertEquals(0.5, tracker.loadOf(1L), 1e-9);
        // A report taken after they started counts them itself; once they end, they no longer count in it.
        Assertions.assertTrue(tracker.take(1L, report(32, 0), now[0] - 100));
        Assertions.assertEquals(0.5, tracker.loadOf(1L), 1e-9);
        running.forEach(BackendLoadTracker.Inflight::release);
        Assertions.assertEquals(0.0, tracker.loadOf(1L), 1e-9);
    }

    @Test
    public void testAReportCountsNoQueryTwice() {
        long[] now = {100_000};
        Backend backend = new Backend(1L, "127.0.0.1", 9050);
        backend.setCpuCores(32);
        BackendLoadTracker tracker = new BackendLoadTracker(id -> id == 1L ? backend : null, () -> now[0]);
        Assertions.assertTrue(tracker.take(1L, report(0, 0), now[0]));
        List<BackendLoadTracker.Inflight> running = new ArrayList<>();
        // 48 queries start at 100,010 ms, 8 at 100,095 ms and 16 at 100,120 ms.
        long[] startMs = {100_010, 100_095, 100_120};
        int[] started = {48, 8, 16};
        for (int s = 0; s < startMs.length; s++) {
            now[0] = startMs[s];
            for (int i = 0; i < started[s]; i++) {
                running.add(tracker.track(List.of(1L)));
            }
        }
        now[0] = 100_600;
        // A report the backend took at 100,090 ms counts the first 48 itself; the others started after it, in the same
        // 100 ms or later, and add to it.
        Assertions.assertTrue(tracker.take(1L, report(48, 0), 100_090));
        Assertions.assertEquals((48 + 8 + 16) / 64.0, tracker.loadOf(1L), 1e-9);
        // Reports at 100,099 and 100,100 ms count the first 56: only the last 16 add to them.
        Assertions.assertTrue(tracker.take(1L, report(56, 0), 100_099));
        Assertions.assertEquals((56 + 16) / 64.0, tracker.loadOf(1L), 1e-9);
        Assertions.assertTrue(tracker.take(1L, report(56, 0), 100_100));
        Assertions.assertEquals((56 + 16) / 64.0, tracker.loadOf(1L), 1e-9);
        running.forEach(BackendLoadTracker.Inflight::release);
    }

    @Test
    public void testAReportIsCorrectedByTheChangesFromItsMillisecondOn() {
        long[] now = {100_000};
        Backend backend = new Backend(1L, "127.0.0.1", 9050);
        backend.setCpuCores(32);
        BackendLoadTracker tracker = new BackendLoadTracker(id -> id == 1L ? backend : null, () -> now[0]);
        List<BackendLoadTracker.Inflight> first = new ArrayList<>();
        for (int i = 0; i < 8; i++) {
            first.add(tracker.track(List.of(1L)));
        }
        // At 100,050 ms, 3 of the 8 end, 4 queries start, and one starts and ends.
        now[0] = 100_050;
        first.subList(0, 3).forEach(BackendLoadTracker.Inflight::release);
        List<BackendLoadTracker.Inflight> second = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            second.add(tracker.track(List.of(1L)));
        }
        tracker.track(List.of(1L)).release();
        // A report the backend took as that millisecond began holds the 8: the changes from it on give the 9 that run.
        Assertions.assertTrue(tracker.take(1L, report(8, 0), now[0]));
        Assertions.assertEquals(9 / 64.0, tracker.loadOf(1L), 1e-9);
        first.forEach(BackendLoadTracker.Inflight::release);
        second.forEach(BackendLoadTracker.Inflight::release);
    }

    @Test
    public void testTheGaugesOfAGoneBackendAreUnknown() {
        long[] now = {100_000};
        Backend backend = new Backend(1L, "127.0.0.1", 9050);
        backend.setCpuCores(8);
        boolean[] present = {true};
        BackendLoadTracker tracker =
                new BackendLoadTracker(id -> id == 1L && present[0] ? backend : null, () -> now[0]);
        Assertions.assertTrue(tracker.take(1L, report(8, 500), now[0]));
        now[0] += 100;
        Assertions.assertArrayEquals(new double[] {0.625, 8, 500, 100}, tracker.gaugeValues(1L), 1e-9);
        present[0] = false;
        Assertions.assertArrayEquals(new double[] {-1, -1, -1, -1}, tracker.gaugeValues(1L), 1e-9);
        Assertions.assertArrayEquals(new double[] {-1, -1, -1, -1}, tracker.gaugeValues(2L), 1e-9);
    }

    @Test
    public void testAReportKeepsItsAgeAndStaysOutOfTheNode() {
        long[] now = {100_000};
        Backend backend = new Backend(1L, "127.0.0.1", 9050);
        backend.setCpuCores(8);
        BackendLoadTracker tracker = new BackendLoadTracker(id -> id == 1L ? backend : null, () -> now[0]);
        // A report the backend took 5.1 s ago is too old to count.
        Assertions.assertTrue(tracker.take(1L, report(16, 100), now[0] - 5100));
        Assertions.assertTrue(Double.isNaN(tracker.loadOf(1L)));
        Assertions.assertTrue(tracker.take(1L, report(16, 100), now[0] - 100));
        Assertions.assertEquals(1.0, tracker.loadOf(1L), 1e-9);
        // A report older than the one the frontend holds is dropped.
        Assertions.assertFalse(tracker.take(1L, report(0, 0), now[0] - 300));
        Assertions.assertEquals(1.0, tracker.loadOf(1L), 1e-9);
        // The node keeps no usage: on a follower, the query queue and MemoryAdmissionGate still see no fresh report.
        Assertions.assertEquals(0, backend.getNumRunningQueries());
        Assertions.assertEquals(0, backend.getCpuUsedPermille());
    }

    @Test
    public void testLeaderPassesOnTheAgeOfAReportAndNotAStaleOne() {
        BackendLoadTracker.Report report = new BackendLoadTracker.Report(new TResourceUsage(), 10_000);
        TUpdateResourceUsageRequest request = BackendLoadTracker.request(1L, report, 10_400);
        Assertions.assertEquals(1L, request.getBackend_id());
        Assertions.assertEquals(400, request.getReport_age_ms());
        Assertions.assertNull(BackendLoadTracker.request(1L, report, 10_000 + BackendLoadTracker.MAX_REPORT_AGE_MS + 1));
    }

    @Test
    public void testOnlyTheLeaderPassesReportsOn() {
        Assertions.assertTrue(BackendLoadTracker.isFrom("172.17.255.32", "172.17.255.32"));
        Assertions.assertFalse(BackendLoadTracker.isFrom("172.17.255.33", "172.17.255.32"));
        Assertions.assertTrue(BackendLoadTracker.isFrom("127.0.0.1", "localhost"));
        Assertions.assertFalse(BackendLoadTracker.isFrom(null, "172.17.255.32"));
        Assertions.assertFalse(BackendLoadTracker.isFrom("172.17.255.32", null));
    }

    @Test
    public void testDecisionLabelsAreBounded() {
        BackendLoadTracker tracker = new BackendLoadTracker(id -> null, () -> 0L);
        for (int i = 0; i < BackendLoadTracker.MAX_DECISION_COUNTERS + 30; i++) {
            tracker.decisionCounter(Decision.SPILL, true, "dc:a", "dc:" + i).increase(1L);
        }
        Assertions.assertEquals(BackendLoadTracker.MAX_DECISION_COUNTERS + 1, tracker.decisionCounterCount());
        String other = BackendLoadTracker.OTHER_LOCATION;
        Assertions.assertEquals(30L, (long) tracker.decisionCounter(Decision.SPILL, true, other, other).getValue());
        // A label set counted before the limit keeps its counter.
        Assertions.assertEquals(1L, (long) tracker.decisionCounter(Decision.SPILL, true, "dc:a", "dc:0").getValue());
    }
}
