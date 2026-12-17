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
import com.starrocks.system.Backend;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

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

    private static Backend backend(int cores, int runningQueries, int cpuUsedPermille) {
        Backend backend = new Backend(1L, "127.0.0.1", 9050);
        backend.setCpuCores(cores);
        backend.updateResourceUsage(runningQueries, 0L, cpuUsedPermille);
        return backend;
    }

    @Test
    public void testLoadIsTheLargerOfRunningQueriesAndCpu() {
        long now = System.currentTimeMillis();
        // 16 running queries on 8 cores at 2 per core: load 1; CPU 100 of 800 is 0.125.
        Assertions.assertEquals(1.0, BackendLoadTracker.load(backend(8, 16, 100), 0, now), 1e-9);
        // The 8 queries this frontend sent since the report count too.
        Assertions.assertEquals(1.5, BackendLoadTracker.load(backend(8, 16, 100), 8, now), 1e-9);
        // CPU 900 of 800, from loads and compactions, makes it hot with few queries.
        Assertions.assertEquals(1.125, BackendLoadTracker.load(backend(8, 2, 900), 0, now), 1e-9);
    }

    @Test
    public void testZeroThresholdIgnoresItsSignal() {
        long now = System.currentTimeMillis();
        Config.replica_location_hot_running_queries_per_core = 0;
        Assertions.assertEquals(0.125, BackendLoadTracker.load(backend(8, 64, 100), 0, now), 1e-9);
        Config.replica_location_hot_running_queries_per_core = 2.0;
        Config.replica_location_hot_cpu_permille = 0;
        Assertions.assertEquals(0.5, BackendLoadTracker.load(backend(8, 8, 1000), 0, now), 1e-9);
    }

    @Test
    public void testNoRecentReportIsNoLoad() {
        Backend backend = backend(8, 16, 100);
        long reportMs = backend.getLastUpdateResourceUsageMs();
        Assertions.assertFalse(Double.isNaN(BackendLoadTracker.load(backend, 0, reportMs + 5000)));
        Assertions.assertTrue(Double.isNaN(BackendLoadTracker.load(backend, 0, reportMs + 5001)));
        Assertions.assertTrue(Double.isNaN(BackendLoadTracker.load(new Backend(2L, "127.0.0.2", 9050), 0, reportMs)));
    }
}
