package com.example.dbapp.storage.wal.impl;

import com.example.dbapp.storage.wal.WalEntry;
import com.example.dbapp.storage.wal.WalEntryCursor;
import com.example.dbapp.storage.wal.WalRecordCodec;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.channels.FileChannel;

final class FileWalCursor implements WalEntryCursor {

    private final FileChannel channel;
    private final WalRecordCodec codec;
    private final long fromLsn;
    private WalEntry current;
    private boolean closed;

    FileWalCursor(FileChannel channel, WalRecordCodec codec, long fromLsn) {
        this.channel = channel;
        this.codec = codec;
        this.fromLsn = fromLsn;
    }

    @Override
    public boolean next() {
        if (closed) throw new IllegalStateException("cursor closed");
        try {
            while (true) {
                WalEntry e = FileWal.readOne(channel, codec);
                if (e == null) {
                    current = null;
                    return false;
                }
                if (e.lsn() >= fromLsn) {
                    current = e;
                    return true;
                }
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public WalEntry entry() {
        if (closed) throw new IllegalStateException("cursor closed");
        if (current == null) throw new IllegalStateException("call next() first");
        return current;
    }

    @Override
    public void close() {
        if (closed) return;
        closed = true;
        try {
            channel.close();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
