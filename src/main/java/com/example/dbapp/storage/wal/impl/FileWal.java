package com.example.dbapp.storage.wal.impl;

import com.example.dbapp.storage.wal.Wal;
import com.example.dbapp.storage.wal.WalEntry;
import com.example.dbapp.storage.wal.WalEntryCursor;
import com.example.dbapp.storage.wal.WalRecord;
import com.example.dbapp.storage.wal.WalRecordCodec;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.atomic.AtomicLong;

public final class FileWal implements Wal {

    private final Path logFile;
    private final WalRecordCodec codec;
    private final FileChannel channel;
    private final AtomicLong lsnCounter;

    public FileWal(Path logFile) {
        this(logFile, new BinaryWalRecordCodec());
    }

    public FileWal(Path logFile, WalRecordCodec codec) {
        this.logFile = logFile;
        this.codec = codec;
        try {
            Path parent = logFile.getParent();
            if (parent != null) Files.createDirectories(parent);
            this.channel = FileChannel.open(logFile,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.READ,
                    StandardOpenOption.WRITE);
            this.channel.position(this.channel.size());
            this.lsnCounter = new AtomicLong(scanMaxLsn());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public long append(WalRecord record) {
        long lsn = lsnCounter.incrementAndGet();
        byte[] payload = codec.encode(record);
        ByteBuffer buf = ByteBuffer.allocate(8 + 4 + payload.length);
        buf.putLong(lsn);
        buf.putInt(payload.length);
        buf.put(payload);
        buf.flip();
        try {
            while (buf.hasRemaining()) {
                channel.write(buf);
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return lsn;
    }

    @Override
    public void fsync() {
        try {
            channel.force(true);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public WalEntryCursor replay() {
        return replayFrom(0L);
    }

    @Override
    public WalEntryCursor replayFrom(long fromLsn) {
        try {
            FileChannel readChannel = FileChannel.open(logFile, StandardOpenOption.READ);
            return new FileWalCursor(readChannel, codec, fromLsn);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public void close() {
        try {
            channel.close();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private long scanMaxLsn() throws IOException {
        long max = 0;
        try (FileChannel ch = FileChannel.open(logFile, StandardOpenOption.READ)) {
            ByteBuffer header = ByteBuffer.allocate(12);
            while (ch.position() < ch.size()) {
                header.clear();
                readFully(ch, header);
                header.flip();
                long lsn = header.getLong();
                int len = header.getInt();
                if (lsn > max) max = lsn;
                ch.position(ch.position() + len);
            }
        }
        return max;
    }

    static void readFully(FileChannel ch, ByteBuffer buf) throws IOException {
        while (buf.hasRemaining()) {
            if (ch.read(buf) == -1) {
                throw new IOException("unexpected EOF");
            }
        }
    }

    static WalEntry readOne(FileChannel ch, WalRecordCodec codec) throws IOException {
        if (ch.position() >= ch.size()) return null;
        ByteBuffer header = ByteBuffer.allocate(12);
        readFully(ch, header);
        header.flip();
        long lsn = header.getLong();
        int len = header.getInt();
        ByteBuffer payload = ByteBuffer.allocate(len);
        readFully(ch, payload);
        return new WalEntry(lsn, codec.decode(payload.array()));
    }
}
