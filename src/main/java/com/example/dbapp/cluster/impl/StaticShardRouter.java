package com.example.dbapp.cluster.impl;

import com.example.dbapp.cluster.NodeRef;
import com.example.dbapp.cluster.ShardId;
import com.example.dbapp.cluster.ShardRouter;
import com.example.dbapp.common.ShardKey;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class StaticShardRouter implements ShardRouter {

    private final Map<ShardId, ShardInfo> topology;
    private final NodeRef self;
    private final List<ShardId> shards;

    public StaticShardRouter(Map<ShardId, ShardInfo> topology, NodeRef self) {
        if (topology == null || topology.isEmpty()) {
            throw new IllegalArgumentException("topology must not be empty");
        }
        if (self == null) {
            throw new IllegalArgumentException("self is required");
        }
        this.topology = Map.copyOf(topology);
        this.self = self;
        List<ShardId> sorted = new ArrayList<>(topology.keySet());
        sorted.sort(Comparator.comparingInt(ShardId::value));
        this.shards = List.copyOf(sorted);
    }

    public static StaticShardRouter singleNode(NodeRef self) {
        return new StaticShardRouter(
                Map.of(new ShardId(0), new ShardInfo(self, List.of())), self);
    }

    @Override
    public ShardId locate(ShardKey key) {
        int index = Math.floorMod(key.value().hashCode(), shards.size());
        return shards.get(index);
    }

    @Override
    public NodeRef leaderOf(ShardId shard) {
        return info(shard).leader();
    }

    @Override
    public List<NodeRef> replicasOf(ShardId shard) {
        return info(shard).replicas();
    }

    public boolean allShardsLocal() {
        for (ShardInfo info : topology.values()) {
            if (!info.leader().equals(self) && !info.replicas().contains(self)) {
                return false;
            }
        }
        return true;
    }

    @Override
    public Set<ShardId> localShards() {
        Set<ShardId> local = new LinkedHashSet<>();
        for (Map.Entry<ShardId, ShardInfo> e : topology.entrySet()) {
            ShardInfo info = e.getValue();
            if (info.leader().equals(self) || info.replicas().contains(self)) {
                local.add(e.getKey());
            }
        }
        return Set.copyOf(local);
    }

    private ShardInfo info(ShardId shard) {
        ShardInfo info = topology.get(shard);
        if (info == null) {
            throw new IllegalArgumentException("unknown shard: " + shard.value());
        }
        return info;
    }
}
