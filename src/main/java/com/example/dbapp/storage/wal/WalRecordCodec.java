package com.example.dbapp.storage.wal;

public interface WalRecordCodec {

    byte[] encode(WalRecord record);

    WalRecord decode(byte[] bytes);
}
