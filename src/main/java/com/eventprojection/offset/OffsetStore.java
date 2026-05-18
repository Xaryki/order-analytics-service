package com.eventprojection.offset;

import java.sql.Connection;
import java.sql.SQLException;

/**
 * Хранилище offset'ов Kafka-consumer'а в PostgreSQL.
 * Позволяет реализовать exactly-once: offset и данные обновляются в одной транзакции.
 */
public interface OffsetStore {

    /**
     * Читает сохранённый offset для указанного топика и партиции.
     * Использует собственное соединение (вне транзакции обработки).
     *
     * @return сохранённый offset, или -1 если записи нет
     */
    long getOffset(String topic, int partition);

    /**
     * Сохраняет offset в рамках переданного соединения (внутри транзакции обработки).
     * Используется UPSERT: INSERT ... ON CONFLICT DO UPDATE.
     */
    void saveOffset(String topic, int partition, long offset, Connection connection) throws SQLException;
}
