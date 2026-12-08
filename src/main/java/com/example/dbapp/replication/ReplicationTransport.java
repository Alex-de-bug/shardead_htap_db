package com.example.dbapp.replication;

import com.example.dbapp.cluster.NodeRef;

public interface ReplicationTransport {

    void send(NodeRef target, LogicalChange change);
}
