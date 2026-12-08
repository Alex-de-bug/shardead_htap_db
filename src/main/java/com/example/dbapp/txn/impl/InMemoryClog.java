package com.example.dbapp.txn.impl;

import com.example.dbapp.common.TxnId;
import com.example.dbapp.txn.Clog;
import com.example.dbapp.txn.TxnStatus;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

public final class InMemoryClog implements Clog {

    private final ConcurrentMap<TxnId, TxnStatus> statuses = new ConcurrentHashMap<>();

    @Override
    public void mark(TxnId xid, TxnStatus status) {
        statuses.put(xid, status);
    }

    @Override
    public TxnStatus status(TxnId xid) {
        return statuses.get(xid);
    }

    @Override
    public Set<TxnId> committedXids() {
        Set<TxnId> committed = new HashSet<>();
        statuses.forEach((xid, status) -> {
            if (status == TxnStatus.COMMITTED) committed.add(xid);
        });
        return Set.copyOf(committed);
    }
}
