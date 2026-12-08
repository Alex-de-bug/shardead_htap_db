package com.example.dbapp.cluster.impl;

import com.example.dbapp.cluster.NodeRef;
import java.util.List;

public record ShardInfo(NodeRef leader, List<NodeRef> replicas) {
    public ShardInfo {
        if (leader == null) {
            throw new IllegalArgumentException("leader is required");
        }
        replicas = replicas == null ? List.of() : List.copyOf(replicas);
    }
}
