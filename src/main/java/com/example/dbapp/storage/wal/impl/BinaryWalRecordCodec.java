package com.example.dbapp.storage.wal.impl;

import com.example.dbapp.common.Mutation;
import com.example.dbapp.common.Op;
import com.example.dbapp.common.Row;
import com.example.dbapp.common.RowKey;
import com.example.dbapp.common.SegmentId;
import com.example.dbapp.common.TableId;
import com.example.dbapp.common.TxnId;
import com.example.dbapp.storage.wal.WalRecord;
import com.example.dbapp.storage.wal.WalRecordCodec;
import com.example.dbapp.txn.TxnStatus;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;

public final class BinaryWalRecordCodec implements WalRecordCodec {

    private static final byte TAG_DATA_CHANGE = 1;
    private static final byte TAG_TXN_BOUNDARY = 2;
    private static final byte TAG_SPILL_MARK = 3;

    private static final byte V_NULL = 0;
    private static final byte V_INT = 1;
    private static final byte V_LONG = 2;
    private static final byte V_STRING = 3;

    @Override
    public byte[] encode(WalRecord record) {
        try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
             DataOutputStream out = new DataOutputStream(baos)) {
            if (record instanceof WalRecord.DataChange dc) {
                out.writeByte(TAG_DATA_CHANGE);
                writeMutation(out, dc.mutation());
            } else if (record instanceof WalRecord.TxnBoundary tb) {
                out.writeByte(TAG_TXN_BOUNDARY);
                out.writeLong(tb.xid().value());
                out.writeByte(tb.status().ordinal());
            } else if (record instanceof WalRecord.SpillMark sm) {
                out.writeByte(TAG_SPILL_MARK);
                out.writeUTF(sm.table().name());
                out.writeLong(sm.segment().value());
            } else {
                throw new IllegalStateException("unknown WalRecord: " + record);
            }
            return baos.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    @Override
    public WalRecord decode(byte[] bytes) {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes))) {
            byte tag = in.readByte();
            return switch (tag) {
                case TAG_DATA_CHANGE -> new WalRecord.DataChange(readMutation(in));
                case TAG_TXN_BOUNDARY -> new WalRecord.TxnBoundary(
                        new TxnId(in.readLong()),
                        TxnStatus.values()[in.readByte()]);
                case TAG_SPILL_MARK -> new WalRecord.SpillMark(
                        new TableId(in.readUTF()),
                        new SegmentId(in.readLong()));
                default -> throw new IllegalStateException("unknown tag " + tag);
            };
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void writeMutation(DataOutputStream out, Mutation m) throws IOException {
        out.writeByte(m.op().ordinal());
        out.writeUTF(m.table().name());
        writeValue(out, m.key().value());
        writeRow(out, m.row());
        out.writeLong(m.xid() == null ? -1L : m.xid().value());
    }

    private Mutation readMutation(DataInputStream in) throws IOException {
        Op op = Op.values()[in.readByte()];
        TableId table = new TableId(in.readUTF());
        RowKey key = new RowKey(readValue(in));
        Row row = readRow(in);
        long xidVal = in.readLong();
        TxnId xid = xidVal == -1L ? null : new TxnId(xidVal);
        return new Mutation(op, table, key, row, xid);
    }

    private void writeRow(DataOutputStream out, Row row) throws IOException {
        if (row == null) {
            out.writeByte(0);
            return;
        }
        out.writeByte(1);
        writeValue(out, row.key().value());
        out.writeInt(row.values().length);
        for (Object v : row.values()) {
            writeValue(out, v);
        }
    }

    private Row readRow(DataInputStream in) throws IOException {
        byte present = in.readByte();
        if (present == 0) {
            return null;
        }
        RowKey key = new RowKey(readValue(in));
        int n = in.readInt();
        Object[] values = new Object[n];
        for (int i = 0; i < n; i++) {
            values[i] = readValue(in);
        }
        return new Row(key, values);
    }

    private void writeValue(DataOutputStream out, Object v) throws IOException {
        if (v == null) {
            out.writeByte(V_NULL);
        } else if (v instanceof Integer i) {
            out.writeByte(V_INT);
            out.writeInt(i);
        } else if (v instanceof Long l) {
            out.writeByte(V_LONG);
            out.writeLong(l);
        } else if (v instanceof String s) {
            out.writeByte(V_STRING);
            out.writeUTF(s);
        } else {
            throw new UnsupportedOperationException("unsupported type " + v.getClass());
        }
    }

    private Object readValue(DataInputStream in) throws IOException {
        byte tag = in.readByte();
        return switch (tag) {
            case V_NULL -> null;
            case V_INT -> in.readInt();
            case V_LONG -> in.readLong();
            case V_STRING -> in.readUTF();
            default -> throw new IllegalStateException("unknown value tag " + tag);
        };
    }
}
