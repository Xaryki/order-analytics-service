package com.eventprojection.degradation;

import com.zaxxer.hikari.HikariDataSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.function.LongSupplier;

/**
 * Контроллер деградации: на основе consumer.lag и использования пула
 * выбирает режим обработки. Вызывается периодически из ConsumerLoop.
 * <p>
 * Пороги переключений (по умолчанию):
 * <ul>
 *   <li>lag &gt; {@code batchLagThreshold} → BATCH</li>
 *   <li>lag &gt; {@code priorityDropLagThreshold} или pool full → PRIORITY_DROP</li>
 *   <li>lag &gt; {@code samplingLagThreshold} → SAMPLING</li>
 * </ul>
 */
public class DegradationController {

    private static final Logger log = LoggerFactory.getLogger(DegradationController.class);

    private final LongSupplier lagSupplier;
    private final HikariDataSource dataSource;
    private final long batchLagThreshold;
    private final long priorityDropLagThreshold;
    private final long samplingLagThreshold;
    private final int samplingFactor;

    private volatile DegradationMode currentMode = DegradationMode.NORMAL;
    private volatile long modeChanges = 0;
    private volatile boolean manualOverride = false;

    public DegradationController(LongSupplier lagSupplier,
                                 HikariDataSource dataSource,
                                 long batchLagThreshold,
                                 long priorityDropLagThreshold,
                                 long samplingLagThreshold,
                                 int samplingFactor) {
        if (samplingFactor < 1) {
            throw new IllegalArgumentException("samplingFactor must be >= 1");
        }
        this.lagSupplier = lagSupplier;
        this.dataSource = dataSource;
        this.batchLagThreshold = batchLagThreshold;
        this.priorityDropLagThreshold = priorityDropLagThreshold;
        this.samplingLagThreshold = samplingLagThreshold;
        this.samplingFactor = samplingFactor;
    }

    public DegradationMode currentMode() {
        return currentMode;
    }

    public int samplingFactor() {
        return samplingFactor;
    }

    public long modeChanges() {
        return modeChanges;
    }

    /**
     * Принудительно установить режим (для тестов и ручного управления).
     * Активирует manual-override: автоматический {@link #evaluate} не будет
     * менять режим, пока не вызван {@link #clearManualOverride()}.
     */
    public void forceMode(DegradationMode mode) {
        manualOverride = true;
        transitionTo(mode, "forced");
    }

    /**
     * Снимает manual-override, чтобы автоматическая оценка снова работала.
     */
    public void clearManualOverride() {
        manualOverride = false;
    }

    public boolean isManualOverride() {
        return manualOverride;
    }

    /**
     * Считывает текущие индикаторы нагрузки и при необходимости меняет режим.
     * Возвращает текущий режим. При активном manual-override не меняет режим.
     */
    public DegradationMode evaluate() {
        if (manualOverride) {
            return currentMode;
        }
        long lag = lagSupplier.getAsLong();
        boolean poolExhausted = isPoolExhausted();

        DegradationMode newMode;
        if (lag > samplingLagThreshold) {
            newMode = DegradationMode.SAMPLING;
        } else if (lag > priorityDropLagThreshold || poolExhausted) {
            newMode = DegradationMode.PRIORITY_DROP;
        } else if (lag > batchLagThreshold) {
            newMode = DegradationMode.BATCH;
        } else {
            newMode = DegradationMode.NORMAL;
        }

        if (newMode != currentMode) {
            transitionTo(newMode, String.format("lag=%d poolExhausted=%s", lag, poolExhausted));
        }
        return newMode;
    }

    private void transitionTo(DegradationMode newMode, String reason) {
        DegradationMode old = currentMode;
        if (old == newMode) {
            return;
        }
        currentMode = newMode;
        modeChanges++;
        log.warn("Degradation mode change: {} -> {} ({})", old, newMode, reason);
    }

    private boolean isPoolExhausted() {
        if (dataSource == null || dataSource.getHikariPoolMXBean() == null) {
            return false;
        }
        return dataSource.getHikariPoolMXBean().getThreadsAwaitingConnection() > 0;
    }
}
