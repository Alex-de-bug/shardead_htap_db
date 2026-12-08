package com.example.dbapp.cluster;

public interface RpcTransport {

    SqlResult execute(NodeRef target, String sql);
}
