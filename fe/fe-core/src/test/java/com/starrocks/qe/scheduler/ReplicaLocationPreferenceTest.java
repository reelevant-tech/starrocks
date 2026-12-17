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
import com.starrocks.qe.scheduler.BackendLatencyProber.LocationTier;
import com.starrocks.qe.scheduler.BackendLoadTracker.Decision;
import com.starrocks.qe.scheduler.ReplicaLocationPreference.Scan;
import com.starrocks.system.Backend;
import com.starrocks.thrift.TNetworkAddress;
import com.starrocks.thrift.TScanRangeLocation;
import com.starrocks.thrift.TScanRangeLocations;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/**
 * The tier choice and the per-tablet fallback of {@link ReplicaLocationPreference}, on tiers a={1}, b={2,3}, c={4}
 * and backend 9 outside every tier.
 */
public class ReplicaLocationPreferenceTest {
    private static final Predicate<Long> ALL_AVAILABLE = id -> true;

    private static ReplicaLocationPreference tiers() {
        return new ReplicaLocationPreference(List.of("a", "b", "c"), List.of(Set.of(1L), Set.of(2L, 3L), Set.of(4L)));
    }

    private static TScanRangeLocations range(long... backendIds) {
        TScanRangeLocations range = new TScanRangeLocations();
        for (long backendId : backendIds) {
            TScanRangeLocation location = new TScanRangeLocation(new TNetworkAddress("127.0.0." + backendId, 9060));
            location.setBackend_id(backendId);
            range.addToLocations(location);
        }
        return range;
    }

    /**
     * @return one scan per list of ranges, with no row estimate
     */
    @SafeVarargs
    private static List<Scan> scans(List<TScanRangeLocations>... scans) {
        return Arrays.stream(scans).map(ranges -> new Scan(ranges, -1)).collect(Collectors.toList());
    }

    private static List<Long> backendIds(List<TScanRangeLocation> locations) {
        return locations.stream().map(TScanRangeLocation::getBackend_id).collect(Collectors.toList());
    }

    private static List<Long> preferred(ReplicaLocationPreference preference, TScanRangeLocations range,
                                        Predicate<Long> available) {
        return backendIds(preference.preferLocations(range.getLocations(), available));
    }

    @Test
    public void testFirstTierWithEveryTabletIsChosen() {
        ReplicaLocationPreference preference = tiers();
        preference.prepare(scans(List.of(range(1, 2, 4), range(1, 3))), ALL_AVAILABLE);
        Assertions.assertEquals("a", preference.getChosenTierName());
        Assertions.assertFalse(preference.isSplit());
        Assertions.assertEquals(List.of(1L), preferred(preference, range(1, 2, 4), ALL_AVAILABLE));
        Assertions.assertEquals(List.of(1L), preference.preferBackends(List.of(4L, 2L, 1L), ALL_AVAILABLE));
    }

    @Test
    public void testPartialFirstTierIsKeptAndItsMissingTabletsAreReadFromTheNextTier() {
        ReplicaLocationPreference preference = tiers();
        // Tier b has every tablet, but the nearest tier has one: the query stays there and reads the other one in b.
        preference.prepare(scans(List.of(range(1, 2), range(2, 3))), ALL_AVAILABLE);
        Assertions.assertEquals("a", preference.getChosenTierName());
        Assertions.assertTrue(preference.isSplit());
        Assertions.assertEquals(List.of(1L), preferred(preference, range(1, 2), ALL_AVAILABLE));
        Assertions.assertEquals(List.of(2L, 3L), preferred(preference, range(2, 3), ALL_AVAILABLE));
    }

    @Test
    public void testFirstTierWithoutAnyTabletIsSkipped() {
        ReplicaLocationPreference preference = tiers();
        preference.prepare(scans(List.of(range(2, 4), range(3))), ALL_AVAILABLE);
        Assertions.assertEquals("b", preference.getChosenTierName());
        Assertions.assertFalse(preference.isSplit());
        Assertions.assertEquals(List.of(2L), preferred(preference, range(2, 4), ALL_AVAILABLE));
    }

    @Test
    public void testManyRowsOutsideTheNearestTierMoveTheQueryToACompleteTier() {
        long maxRows = Config.prefer_replica_location_split_max_rows;
        try {
            Config.prefer_replica_location_split_max_rows = 1000;
            List<TScanRangeLocations> ranges = List.of(range(1, 2), range(2, 3));

            // Half of the tablets of the scan are outside tier a: 1,000 of its 2,000 rows, which is not above the limit.
            ReplicaLocationPreference preference = tiers();
            preference.prepare(List.of(new Scan(ranges, 2000)), ALL_AVAILABLE);
            Assertions.assertEquals("a", preference.getChosenTierName());
            Assertions.assertTrue(preference.isSplit());

            preference = tiers();
            preference.prepare(List.of(new Scan(ranges, 2002)), ALL_AVAILABLE);
            Assertions.assertEquals("b", preference.getChosenTierName());
            Assertions.assertFalse(preference.isSplit());
            Assertions.assertEquals(List.of(2L), preferred(preference, range(1, 2), ALL_AVAILABLE));

            // The rows of a scan that is entirely in tier a do not count, nor does a scan without an estimate.
            preference = tiers();
            preference.prepare(List.of(new Scan(List.of(range(1, 2)), 1000000), new Scan(ranges, 2000),
                    new Scan(List.of(range(2)), -1)), ALL_AVAILABLE);
            Assertions.assertEquals("a", preference.getChosenTierName());

            // No tier has every tablet: the query stays in the nearest one whatever the rows.
            preference = tiers();
            preference.prepare(List.of(new Scan(List.of(range(1, 2), range(4)), 1000000)), ALL_AVAILABLE);
            Assertions.assertEquals("a", preference.getChosenTierName());
            Assertions.assertTrue(preference.isSplit());
        } finally {
            Config.prefer_replica_location_split_max_rows = maxRows;
        }
    }

    @Test
    public void testSplitQueryReadsMissingTabletsFromTheNearestTier() {
        ReplicaLocationPreference preference = tiers();
        // Every tier covers one tablet of two: the first one is chosen, and the other tablets come from the next
        // tiers in order, then from backends outside every tier.
        preference.prepare(scans(List.of(range(1, 4)), List.of(range(2, 9))), ALL_AVAILABLE);
        Assertions.assertEquals("a", preference.getChosenTierName());
        Assertions.assertTrue(preference.isSplit());
        Assertions.assertEquals(List.of(1L), preferred(preference, range(1, 4), ALL_AVAILABLE));
        Assertions.assertEquals(List.of(2L), preferred(preference, range(9, 2), ALL_AVAILABLE));
        Assertions.assertEquals(List.of(4L), preferred(preference, range(9, 4), ALL_AVAILABLE));
        Assertions.assertEquals(List.of(2L), preferred(preference, range(4, 2), ALL_AVAILABLE));
    }

    @Test
    public void testDeadBackendsDoNotCount() {
        ReplicaLocationPreference preference = tiers();
        Predicate<Long> available = id -> id != 1L;
        preference.prepare(scans(List.of(range(1, 2))), available);
        Assertions.assertEquals("b", preference.getChosenTierName());
        Assertions.assertFalse(preference.isSplit());
        Assertions.assertEquals(List.of(2L), preferred(preference, range(1, 2), available));
        // With no available replica, every location is returned for the caller to report the failure.
        Assertions.assertEquals(List.of(1L), preferred(preference, range(1), available));
        Assertions.assertEquals(List.of(1L), preference.preferBackends(List.of(1L), available));
    }

    @Test
    public void testBackendsOutsideEveryTierComeLast() {
        ReplicaLocationPreference preference = tiers();
        preference.prepare(scans(List.of(range(9))), ALL_AVAILABLE);
        Assertions.assertTrue(preference.isSplit());
        Assertions.assertEquals(List.of(9L), preferred(preference, range(9), ALL_AVAILABLE));
        Assertions.assertEquals(List.of(3L), preferred(preference, range(9, 3), ALL_AVAILABLE));
    }

    @Test
    public void testNoTabletKeepsTheFirstTier() {
        ReplicaLocationPreference preference = tiers();
        preference.prepare(List.of(), ALL_AVAILABLE);
        Assertions.assertEquals("a", preference.getChosenTierName());
        Assertions.assertFalse(preference.isSplit());
    }

    @Test
    public void testTiersOrderedByRoundTrip() {
        BackendLatencyProber prober = new BackendLatencyProber();
        List<Backend> backends = List.of(backend(1, "dc", "a"), backend(2, "dc", "b"), backend(3, "dc", "b"),
                backend(4, "dc", "c"), backend(9, null, null));
        prober.setRttMsForTest(1L, 4.6);
        prober.setRttMsForTest(2L, 0.1);
        prober.setRttMsForTest(3L, 5.0);
        prober.setRttMsForTest(4L, 1.8);

        // The round trip of a tier of two backends is the larger one, so that one far backend is not hidden: dc:b
        // ranks behind dc:c and dc:a despite its 0.1 ms backend.
        List<LocationTier> tiers = prober.tiersOf(backends);
        Assertions.assertEquals(List.of("dc:c", "dc:a", "dc:b", BackendLatencyProber.NO_LOCATION),
                tiers.stream().map(tier -> tier.location).collect(Collectors.toList()));
        Assertions.assertEquals(1.8, tiers.get(0).rttMs);
        Assertions.assertEquals(5.0, tiers.get(2).rttMs);
        Assertions.assertEquals(Set.of(2L, 3L), tiers.get(2).backendIds);
        Assertions.assertTrue(Double.isNaN(tiers.get(3).rttMs));

        prober.setRttMsForTest(1L, 0.05);
        Assertions.assertEquals("dc:a", prober.tiersOf(backends).get(0).location);
    }

    private static Backend backend(long id, String locationKey, String locationValue) {
        Backend backend = new Backend(id, "127.0.0." + id, 9050);
        if (locationKey != null) {
            backend.setLocation(Map.of(locationKey, locationValue));
        }
        return backend;
    }

    @Test
    public void testPreferredBackendsKeepTheirOrder() {
        ReplicaLocationPreference preference = tiers();
        preference.prepare(scans(List.of(range(2, 3))), ALL_AVAILABLE);
        Assertions.assertEquals(Arrays.asList(3L, 2L), preference.preferBackends(List.of(3L, 2L, 9L), ALL_AVAILABLE));
    }

    /**
     * A load per backend, and what the tier choice counted.
     */
    private static class RecordingLoad implements ReplicaLocationPreference.LoadView {
        private final Map<Long, Double> loads;
        private final List<String> counted = new ArrayList<>();

        RecordingLoad(Map<Long, Double> loads) {
            this.loads = loads;
        }

        @Override
        public double loadOf(long backendId) {
            return loads.getOrDefault(backendId, Double.NaN);
        }

        @Override
        public void count(Decision decision, boolean applied, String from, String to) {
            counted.add(decision.label() + " applied=" + applied + " " + from + "->" + to);
        }
    }

    private static ReplicaLocationPreference tiers(RecordingLoad load) {
        return new ReplicaLocationPreference(List.of("a", "b", "c"), List.of(Set.of(1L), Set.of(2L, 3L), Set.of(4L)), load);
    }

    // Backend 1, alone in tier a, is hot enough to send every query away; tier b has both tablets, tier c one.
    private static final List<TScanRangeLocations> HOT_A_RANGES = List.of(range(1, 2, 3, 4), range(1, 3));

    @Test
    public void testHotTierSendsTheQueryToACoolerTierWhenTheLoadIsApplied() {
        boolean apply = Config.replica_location_load_balance;
        try {
            Config.replica_location_load_balance = true;
            RecordingLoad load = new RecordingLoad(Map.of(1L, 2.0, 2L, 0.5, 3L, 0.1, 4L, 0.0));
            ReplicaLocationPreference preference = tiers(load);
            preference.prepare(scans(HOT_A_RANGES), ALL_AVAILABLE);
            Assertions.assertEquals("b", preference.getChosenTierName());
            Assertions.assertEquals(Decision.SPILL, preference.getLoadDecision());
            Assertions.assertFalse(preference.isSplit());
            Assertions.assertEquals(List.of("spill applied=true a->b"), load.counted);
            // The least loaded backend of tier b comes first there.
            Assertions.assertEquals(List.of(3L, 2L), preferred(preference, range(1, 2, 3, 4), ALL_AVAILABLE));
        } finally {
            Config.replica_location_load_balance = apply;
        }
    }

    @Test
    public void testObservedLoadOnlyCountsWhatItWouldDo() {
        boolean apply = Config.replica_location_load_balance;
        try {
            Config.replica_location_load_balance = false;
            RecordingLoad load = new RecordingLoad(Map.of(1L, 2.0, 2L, 0.5, 3L, 0.1, 4L, 0.0));
            ReplicaLocationPreference preference = tiers(load);
            preference.prepare(scans(HOT_A_RANGES), ALL_AVAILABLE);
            Assertions.assertEquals("a", preference.getChosenTierName());
            Assertions.assertEquals(Decision.SPILL, preference.getLoadDecision());
            Assertions.assertEquals(List.of("spill applied=false a->b"), load.counted);
            Assertions.assertEquals(List.of(1L), preferred(preference, range(1, 2, 3, 4), ALL_AVAILABLE));
        } finally {
            Config.replica_location_load_balance = apply;
        }
    }

    @Test
    public void testUnknownLoadLeavesTheLocationsAlone() {
        boolean apply = Config.replica_location_load_balance;
        try {
            Config.replica_location_load_balance = true;
            RecordingLoad load = new RecordingLoad(Map.of());
            ReplicaLocationPreference preference = tiers(load);
            preference.prepare(scans(HOT_A_RANGES), ALL_AVAILABLE);
            Assertions.assertEquals("a", preference.getChosenTierName());
            Assertions.assertEquals(Decision.NO_SIGNAL, preference.getLoadDecision());
            Assertions.assertEquals(List.of("no_signal applied=true a->a"), load.counted);
        } finally {
            Config.replica_location_load_balance = apply;
        }
    }

    @Test
    public void testOnlyATierWithEveryTabletTakesTheQuery() {
        boolean apply = Config.replica_location_load_balance;
        try {
            Config.replica_location_load_balance = true;
            // Tier b is the coolest but misses the second tablet: the query goes to tier c, which has both.
            RecordingLoad load = new RecordingLoad(Map.of(1L, 2.0, 2L, 0.0, 3L, 0.0, 4L, 0.3));
            ReplicaLocationPreference preference = tiers(load);
            preference.prepare(scans(List.of(range(1, 2, 4), range(1, 4))), ALL_AVAILABLE);
            Assertions.assertEquals("c", preference.getChosenTierName());
            Assertions.assertFalse(preference.isSplit());
            Assertions.assertEquals(List.of("spill applied=true a->c"), load.counted);
        } finally {
            Config.replica_location_load_balance = apply;
        }
    }

    @Test
    public void testLeastLoadedBackendComesFirstInsideTheTier() {
        boolean apply = Config.replica_location_load_balance;
        try {
            Config.replica_location_load_balance = true;
            RecordingLoad load = new RecordingLoad(Map.of(2L, 0.7, 3L, 0.2));
            ReplicaLocationPreference preference = tiers(load);
            preference.prepare(scans(List.of(range(2, 3))), ALL_AVAILABLE);
            Assertions.assertEquals("b", preference.getChosenTierName());
            Assertions.assertEquals(Decision.LOCAL, preference.getLoadDecision());
            Assertions.assertEquals(List.of(3L, 2L), preferred(preference, range(2, 3), ALL_AVAILABLE));
            Assertions.assertEquals(List.of(3L, 2L), preference.preferBackends(List.of(2L, 3L), ALL_AVAILABLE));
        } finally {
            Config.replica_location_load_balance = apply;
        }
    }

    @Test
    public void testAHotBackendReadsNothingThatACoolerOneOfItsTierHas() {
        boolean apply = Config.replica_location_load_balance;
        try {
            Config.replica_location_load_balance = true;
            // Tier b takes the query from the hot backend 1 for its idle backend 3: its hot backend 2 reads none of the
            // tablets, which the backend selector would otherwise spread over 2 and 3.
            RecordingLoad load = new RecordingLoad(Map.of(1L, 1.5, 2L, 2.0, 3L, 0.0));
            ReplicaLocationPreference preference = tiers(load);
            preference.prepare(scans(List.of(range(1, 2, 3), range(1, 2, 3))), ALL_AVAILABLE);
            Assertions.assertEquals("b", preference.getChosenTierName());
            Assertions.assertEquals(List.of("spill applied=true a->b"), load.counted);
            Assertions.assertEquals(List.of(3L), preferred(preference, range(1, 2, 3), ALL_AVAILABLE));
            Assertions.assertEquals(List.of(3L), preference.preferBackends(List.of(2L, 3L), ALL_AVAILABLE));
            // When every backend of the tier that has the tablet is hot, they all read it, the least loaded first.
            load = new RecordingLoad(Map.of(1L, 0.5, 2L, 2.0, 3L, 1.2));
            preference = tiers(load);
            preference.prepare(scans(List.of(range(2, 3))), ALL_AVAILABLE);
            Assertions.assertEquals(List.of(3L, 2L), preferred(preference, range(2, 3), ALL_AVAILABLE));
        } finally {
            Config.replica_location_load_balance = apply;
        }
    }

    @Test
    public void testObservedLoadKeepsTheOrderOfTheBackends() {
        boolean apply = Config.replica_location_load_balance;
        try {
            Config.replica_location_load_balance = false;
            // Backend 3 is the least loaded of tier b, but without the flag the order is the one without any load.
            RecordingLoad load = new RecordingLoad(Map.of(2L, 0.7, 3L, 0.2));
            ReplicaLocationPreference observed = tiers(load);
            observed.prepare(scans(List.of(range(2, 3))), ALL_AVAILABLE);
            ReplicaLocationPreference withoutLoad = tiers();
            withoutLoad.prepare(scans(List.of(range(2, 3))), ALL_AVAILABLE);
            Assertions.assertEquals(preferred(withoutLoad, range(2, 3), ALL_AVAILABLE),
                    preferred(observed, range(2, 3), ALL_AVAILABLE));
            Assertions.assertEquals(List.of(2L, 3L), preferred(observed, range(2, 3), ALL_AVAILABLE));
            Assertions.assertEquals(withoutLoad.preferBackends(List.of(2L, 3L), ALL_AVAILABLE),
                    observed.preferBackends(List.of(2L, 3L), ALL_AVAILABLE));
        } finally {
            Config.replica_location_load_balance = apply;
        }
    }

    @Test
    public void testATierIsAsLoadedAsTheReplicasThatWouldReadTheQuery() {
        boolean apply = Config.replica_location_load_balance;
        try {
            Config.replica_location_load_balance = true;
            // Tier b has an idle backend 3, but the tablet is only on backend 2 there, hotter than backend 1.
            RecordingLoad load = new RecordingLoad(Map.of(1L, 1.5, 2L, 2.0, 3L, 0.0));
            ReplicaLocationPreference preference = tiers(load);
            preference.prepare(scans(List.of(range(1, 2))), ALL_AVAILABLE);
            Assertions.assertEquals("a", preference.getChosenTierName());
            Assertions.assertEquals(List.of("hot_kept applied=true a->a"), load.counted);
            // Two tablets in tier b, read by backends 2 and 3: the tier is as loaded as backend 3, the more loaded one.
            // Backend 1 at 1.2 is hot, tier b at 0.9 is neither cool nor 30 % less loaded: the query stays.
            load = new RecordingLoad(Map.of(1L, 1.2, 2L, 0.1, 3L, 0.9));
            preference = tiers(load);
            preference.prepare(scans(List.of(range(1, 2), range(1, 3))), ALL_AVAILABLE);
            Assertions.assertEquals("a", preference.getChosenTierName());
            Assertions.assertEquals(List.of("hot_kept applied=true a->a"), load.counted);
        } finally {
            Config.replica_location_load_balance = apply;
        }
    }

    private static Backend backendIn(long id, String key, String value) {
        Backend backend = new Backend(id, "127.0.0." + id, 9050);
        backend.setLocation(key == null ? Map.of() : Map.of(key, value));
        return backend;
    }

    @Test
    public void testATierIsNamedByTheLocationsOfItsBackends() {
        Assertions.assertEquals("dc:a,dc:b", ReplicaLocationPreference.locationsOf(
                List.of(backendIn(1, "dc", "b"), backendIn(2, "dc", "a"), backendIn(3, "dc", "b"))));
        Assertions.assertEquals(",dc:a", ReplicaLocationPreference.locationsOf(
                List.of(backendIn(1, "dc", "a"), backendIn(2, null, null))));
        Assertions.assertEquals(ReplicaLocationPreference.NO_BACKEND, ReplicaLocationPreference.locationsOf(List.of()));
    }
}
