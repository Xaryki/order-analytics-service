package com.eventprojection.degradation;

/**
 * Режимы деградации сервиса при росте нагрузки.
 * <p>
 * Переход вверх (нормальный → деградация) и вниз (деградация → нормальный)
 * определяется {@link DegradationController} на основе consumer.lag и
 * использования connection pool'а.
 */
public enum DegradationMode {
    /** Поштучная обработка, без потерь. */
    NORMAL,
    /** Batch-обработка: события одной партиции пишутся в одной транзакции. */
    BATCH,
    /** Пропускаем ItemAdded, сохраняем status-события (статусы важнее items_count). */
    PRIORITY_DROP,
    /** Обрабатываем только каждое N-ое событие — витрина неполная, но сервис выживает. */
    SAMPLING
}
