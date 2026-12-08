package com.example.dbapp.storage.spill.impl;

import com.example.dbapp.storage.MemoryBounded;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WatermarkSpillPolicyTest {

    @Test
    void thresholdBelowZeroRejected() {
        assertThrows(IllegalArgumentException.class, () -> new WatermarkSpillPolicy(-0.1));
    }

    @Test
    void thresholdAboveOneRejected() {
        assertThrows(IllegalArgumentException.class, () -> new WatermarkSpillPolicy(1.1));
    }

    @Test
    void belowWatermarkDoesNotSpill() {
        WatermarkSpillPolicy p = new WatermarkSpillPolicy(0.8);
        assertFalse(p.shouldSpill(bounded(70, 100)));
    }

    @Test
    void atExactWatermarkSpills() {
        WatermarkSpillPolicy p = new WatermarkSpillPolicy(0.8);
        assertTrue(p.shouldSpill(bounded(80, 100)));
    }

    @Test
    void aboveWatermarkSpills() {
        WatermarkSpillPolicy p = new WatermarkSpillPolicy(0.8);
        assertTrue(p.shouldSpill(bounded(99, 100)));
    }

    @Test
    void thresholdOneRequiresFullUsage() {
        WatermarkSpillPolicy p = new WatermarkSpillPolicy(1.0);
        assertFalse(p.shouldSpill(bounded(99, 100)));
        assertTrue(p.shouldSpill(bounded(100, 100)));
    }

    @Test
    void thresholdZeroSpillsImmediately() {
        WatermarkSpillPolicy p = new WatermarkSpillPolicy(0.0);
        assertTrue(p.shouldSpill(bounded(0, 100)));
    }

    private MemoryBounded bounded(long used, long limit) {
        return new MemoryBounded() {
            @Override public long bytesUsed() { return used; }
            @Override public long bytesLimit() { return limit; }
        };
    }
}
