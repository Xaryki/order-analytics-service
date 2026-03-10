package com.eventprojection.dispatcher;

import com.eventprojection.offset.OffsetStore;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * Stub OffsetStore для unit-тестов: ничего не сохраняет.
 */
class StubOffsetStore implements OffsetStore {

    long lastSavedOffset = -1;
    String lastSavedTopic;
    int lastSavedPartition = -1;
    int saveCalls = 0;

    @Override
    public long getOffset(String topic, int partition) {
        return -1;
    }

    @Override
    public void saveOffset(String topic, int partition, long offset, Connection connection) throws SQLException {
        lastSavedTopic = topic;
        lastSavedPartition = partition;
        lastSavedOffset = offset;
        saveCalls++;
    }
}
