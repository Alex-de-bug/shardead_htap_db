package com.example.dbapp.txn.impl;

import com.example.dbapp.common.TxnId;
import com.example.dbapp.txn.TxnStatus;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class InMemoryClogTest {

    @Test
    void unknownXidReturnsNull() {
        InMemoryClog clog = new InMemoryClog();
        assertNull(clog.status(new TxnId(42)));
    }

    @Test
    void markThenStatus() {
        InMemoryClog clog = new InMemoryClog();
        TxnId x = new TxnId(1);
        clog.mark(x, TxnStatus.COMMITTED);
        assertEquals(TxnStatus.COMMITTED, clog.status(x));
    }

    @Test
    void subsequentMarkOverrides() {
        InMemoryClog clog = new InMemoryClog();
        TxnId x = new TxnId(1);
        clog.mark(x, TxnStatus.COMMITTED);
        clog.mark(x, TxnStatus.ABORTED);
        assertEquals(TxnStatus.ABORTED, clog.status(x));
    }

    @Test
    void concurrentMarksAllVisible() throws InterruptedException {
        InMemoryClog clog = new InMemoryClog();
        int n = 100;
        ExecutorService pool = Executors.newFixedThreadPool(16);
        CountDownLatch latch = new CountDownLatch(n);
        try {
            for (int i = 1; i <= n; i++) {
                int id = i;
                pool.submit(() -> {
                    clog.mark(new TxnId(id), TxnStatus.COMMITTED);
                    latch.countDown();
                });
            }
            assertTrue(latch.await(5, TimeUnit.SECONDS));
        } finally {
            pool.shutdown();
        }
        for (int i = 1; i <= n; i++) {
            assertEquals(TxnStatus.COMMITTED, clog.status(new TxnId(i)));
        }
    }
}
