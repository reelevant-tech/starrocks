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

package com.starrocks.pseudocluster;

import com.starrocks.catalog.OlapTable;
import com.starrocks.catalog.Partition;
import com.starrocks.catalog.Replica;
import com.starrocks.catalog.Tablet;
import com.starrocks.common.Config;
import com.starrocks.server.GlobalStateMgr;
import com.starrocks.system.Backend;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

public class CreateTableWithQuorumReplicasTest {
    private static final String NOT_ENOUGH_BACKENDS =
            "Table replication num should be less than of equal to the number of available BE nodes";

    @BeforeAll
    public static void setUp() throws Exception {
        Config.tablet_sched_checker_interval_seconds = 1;
        Config.tablet_sched_repair_delay_factor_second = 1;
        PseudoBackend.reportIntervalMs = 1000;
        PseudoCluster.getOrCreateWithRandomPort(true, 3);
        GlobalStateMgr.getCurrentState().getTabletChecker().setInterval(500);
        GlobalStateMgr.getCurrentState().getTabletScheduler().setInterval(500);
        PseudoCluster.getInstance().runSql(null, "create database test");
    }

    @AfterAll
    public static void tearDown() throws Exception {
        PseudoCluster.getInstance().runSql(null, "drop database test force");
        PseudoCluster.getInstance().shutdown(true);
    }

    @AfterEach
    public void restoreBackends() throws Exception {
        Config.enable_create_tablet_with_quorum_replicas = false;
        for (PseudoBackend backend : PseudoCluster.getInstance().getBackends()) {
            setBackendDown(backend.getId(), false);
        }
    }

    private static void setBackendDown(long backendId, boolean down) throws Exception {
        PseudoCluster.getInstance().getBackend(backendId).setShutdown(down);
        Backend backend = GlobalStateMgr.getCurrentState().getNodeMgr().getClusterInfo().getBackend(backendId);
        if (down) {
            backend.setAlive(false);
        }
        long deadline = System.currentTimeMillis() + 60_000;
        while (backend.isAlive() == down) {
            Assertions.assertTrue(System.currentTimeMillis() < deadline, "backend " + backendId + " alive state");
            Thread.sleep(200);
        }
    }

    private static List<Set<Long>> replicaBackendIds(String tableName) {
        OlapTable table = (OlapTable) GlobalStateMgr.getCurrentState().getLocalMetastore().getTable("test", tableName);
        List<Set<Long>> result = new ArrayList<>();
        for (Partition partition : table.getAllPartitions()) {
            for (Tablet tablet : partition.getDefaultPhysicalPartition().getLatestBaseIndex().getTablets()) {
                result.add(tablet.getAllReplicas().stream().map(Replica::getBackendId).collect(Collectors.toSet()));
            }
        }
        return result;
    }

    private static void assertCreateRefused(String sql) {
        SQLException e = Assertions.assertThrows(SQLException.class, () -> PseudoCluster.getInstance().runSql("test", sql));
        Assertions.assertTrue(e.getMessage().contains(NOT_ENOUGH_BACKENDS), e.getMessage());
    }

    @Test
    public void testCreateWithQuorumWhileBackendDown() throws Exception {
        PseudoCluster cluster = PseudoCluster.getInstance();
        long downBackendId = cluster.getBackends().iterator().next().getId();
        setBackendDown(downBackendId, true);

        String table = PseudoCluster.newCreateTableSqlBuilder().setTableName("t_quorum").setBuckets(4).build();
        assertCreateRefused(table);

        Config.enable_create_tablet_with_quorum_replicas = true;
        cluster.runSqls("test", table, PseudoCluster.buildInsertSql("test", "t_quorum"));
        List<Set<Long>> replicas = replicaBackendIds("t_quorum");
        Assertions.assertEquals(4, replicas.size());
        for (Set<Long> backendIds : replicas) {
            Assertions.assertEquals(2, backendIds.size());
            Assertions.assertFalse(backendIds.contains(downBackendId));
        }

        // a partition added while the backend is down, as an automatic partition would be
        cluster.runSqls("test",
                "create table t_partitioned (dt date not null, id bigint not null) duplicate key(dt) " +
                        "partition by range(dt) (partition p1 values less than ('2026-01-01')) " +
                        "distributed by hash(id) buckets 2 properties (\"replication_num\" = \"3\")",
                "alter table t_partitioned add partition p2 values less than ('2026-02-01')");
        for (Set<Long> backendIds : replicaBackendIds("t_partitioned")) {
            Assertions.assertEquals(2, backendIds.size());
        }

        // more replicas than the cluster has backends stays refused
        assertCreateRefused(PseudoCluster.newCreateTableSqlBuilder().setTableName("t_too_many").setReplication(4).build());

        // the tablet scheduler adds the missing replica on the backend once it is back
        setBackendDown(downBackendId, false);
        long deadline = System.currentTimeMillis() + 120_000;
        while (!replicaBackendIds("t_quorum").stream().allMatch(backendIds -> backendIds.size() == 3)
                || !replicaBackendIds("t_partitioned").stream().allMatch(backendIds -> backendIds.size() == 3)) {
            Assertions.assertTrue(System.currentTimeMillis() < deadline, "missing replicas not repaired");
            Thread.sleep(500);
        }
    }

    @Test
    public void testNoQuorumStillRefused() throws Exception {
        Config.enable_create_tablet_with_quorum_replicas = true;
        List<PseudoBackend> backends = new ArrayList<>(PseudoCluster.getInstance().getBackends());
        setBackendDown(backends.get(0).getId(), true);
        setBackendDown(backends.get(1).getId(), true);
        assertCreateRefused(PseudoCluster.newCreateTableSqlBuilder().setTableName("t_no_quorum").build());
    }
}
