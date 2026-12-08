package com.example.dbapp.storage.spill.impl;

import com.example.dbapp.storage.MemoryBounded;
import com.example.dbapp.storage.spill.SpillPolicy;

public final class WatermarkSpillPolicy implements SpillPolicy {

    private final double threshold;

    public WatermarkSpillPolicy(double threshold) {
        if (threshold < 0.0 || threshold > 1.0) {
            throw new IllegalArgumentException("threshold must be in [0, 1], got " + threshold);
        }
        this.threshold = threshold;
    }

    @Override
    public boolean shouldSpill(MemoryBounded source) {
        return source.bytesUsed() >= (long) (source.bytesLimit() * threshold);
    }
}
