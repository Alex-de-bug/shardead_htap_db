package com.example.dbapp.txn;

import com.example.dbapp.common.TxnId;
import java.util.Set;

public interface ClogReader {

    TxnStatus status(TxnId xid);

    default Set<TxnId> committedXids() {
        return Set.of();
    }
}
