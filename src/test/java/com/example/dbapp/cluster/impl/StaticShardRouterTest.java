package com.example.dbapp.cluster.impl;

import com.example.dbapp.cluster.NodeRef;
import com.example.dbapp.cluster.ShardId;
import com.example.dbapp.common.ShardKey;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StaticShardRouterTest {

    private final NodeRef a = new NodeRef("a");
    private final NodeRef b = new NodeRef("b");
    private final NodeRef c = new NodeRef("c");

    @Test
    void locateIsDeterministicAndStaysInsideTopology() {
        StaticShardRouter router = multiNode();
        for (int i = -10; i <= 10; i++) {
            ShardKey key = new ShardKey(i);
            ShardId first = router.locate(key);
            assertEquals(first, router.locate(key), "locate детерминирован");
            assertDoesNotThrow(() -> router.leaderOf(first), "locate возвращает шард из топологии");
        }
    }

    @Test
    void locateDistributesDifferentKeys() {
        StaticShardRouter router = multiNode();
        Set<ShardId> seen = Set.of(
                router.locate(new ShardKey(0)),
                router.locate(new ShardKey(1)));
        assertEquals(2, seen.size(), "два последовательных ключа попадают в разные шарды");
    }

    @Test
    void leaderAndReplicasComeFromTopology() {
        StaticShardRouter router = multiNode();
        assertEquals(a, router.leaderOf(new ShardId(0)));
        assertEquals(List.of(b), router.replicasOf(new ShardId(0)));
        assertEquals(b, router.leaderOf(new ShardId(1)));
        assertEquals(List.of(a), router.replicasOf(new ShardId(1)));
    }

    @Test
    void localShardsIncludeLeaderAndReplicaShards() {
        StaticShardRouter router = multiNode();
        assertEquals(Set.of(new ShardId(0), new ShardId(1)), router.localShards());
    }

    @Test
    void localShardsExcludeShardsNotHeldBySelf() {
        StaticShardRouter router = new StaticShardRouter(Map.of(
                new ShardId(0), new ShardInfo(a, List.of()),
                new ShardId(1), new ShardInfo(b, List.of(c))), c);
        assertEquals(Set.of(new ShardId(1)), router.localShards());
    }

    @Test
    void unknownShardThrows() {
        StaticShardRouter router = multiNode();
        assertThrows(IllegalArgumentException.class, () -> router.leaderOf(new ShardId(99)));
        assertThrows(IllegalArgumentException.class, () -> router.replicasOf(new ShardId(99)));
    }

    @Test
    void emptyTopologyRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> new StaticShardRouter(Map.of(), a));
    }

    @Test
    void singleNodePutsEveryKeyOnShardZero() {
        StaticShardRouter router = StaticShardRouter.singleNode(a);
        assertEquals(new ShardId(0), router.locate(new ShardKey(1)));
        assertEquals(new ShardId(0), router.locate(new ShardKey("anything")));
        assertEquals(a, router.leaderOf(new ShardId(0)));
        assertTrue(router.replicasOf(new ShardId(0)).isEmpty());
        assertEquals(Set.of(new ShardId(0)), router.localShards());
    }

    private StaticShardRouter multiNode() {
        return new StaticShardRouter(Map.of(
                new ShardId(0), new ShardInfo(a, List.of(b)),
                new ShardId(1), new ShardInfo(b, List.of(a))), a);
    }
}
