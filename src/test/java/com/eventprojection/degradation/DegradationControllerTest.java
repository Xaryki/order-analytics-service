package com.eventprojection.degradation;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DegradationControllerTest {

    @Test
    void shouldStayNormalUnderLowLag() {
        AtomicLong lag = new AtomicLong(0);
        DegradationController controller = new DegradationController(
                lag::get, null, 100, 500, 2000, 5);

        assertThat(controller.evaluate()).isEqualTo(DegradationMode.NORMAL);
        assertThat(controller.currentMode()).isEqualTo(DegradationMode.NORMAL);
    }

    @Test
    void shouldSwitchToBatchAboveBatchThreshold() {
        AtomicLong lag = new AtomicLong(0);
        DegradationController controller = new DegradationController(
                lag::get, null, 100, 500, 2000, 5);

        lag.set(150);
        assertThat(controller.evaluate()).isEqualTo(DegradationMode.BATCH);
    }

    @Test
    void shouldSwitchToPriorityDropAboveThreshold() {
        AtomicLong lag = new AtomicLong(0);
        DegradationController controller = new DegradationController(
                lag::get, null, 100, 500, 2000, 5);

        lag.set(600);
        assertThat(controller.evaluate()).isEqualTo(DegradationMode.PRIORITY_DROP);
    }

    @Test
    void shouldSwitchToSamplingAboveThreshold() {
        AtomicLong lag = new AtomicLong(0);
        DegradationController controller = new DegradationController(
                lag::get, null, 100, 500, 2000, 5);

        lag.set(3000);
        assertThat(controller.evaluate()).isEqualTo(DegradationMode.SAMPLING);
    }

    @Test
    void shouldRecoverToNormalWhenLagDrops() {
        AtomicLong lag = new AtomicLong(0);
        DegradationController controller = new DegradationController(
                lag::get, null, 100, 500, 2000, 5);

        lag.set(3000);
        controller.evaluate();
        assertThat(controller.currentMode()).isEqualTo(DegradationMode.SAMPLING);

        lag.set(50);
        assertThat(controller.evaluate()).isEqualTo(DegradationMode.NORMAL);
        assertThat(controller.currentMode()).isEqualTo(DegradationMode.NORMAL);
    }

    @Test
    void shouldTrackModeChanges() {
        AtomicLong lag = new AtomicLong(0);
        DegradationController controller = new DegradationController(
                lag::get, null, 100, 500, 2000, 5);

        assertThat(controller.modeChanges()).isZero();

        lag.set(200);
        controller.evaluate(); // -> BATCH (1)
        lag.set(700);
        controller.evaluate(); // -> PRIORITY_DROP (2)
        lag.set(3000);
        controller.evaluate(); // -> SAMPLING (3)
        lag.set(0);
        controller.evaluate(); // -> NORMAL (4)

        assertThat(controller.modeChanges()).isEqualTo(4);
    }

    @Test
    void evaluatingWithUnchangedLagDoesNotCountAsChange() {
        AtomicLong lag = new AtomicLong(0);
        DegradationController controller = new DegradationController(
                lag::get, null, 100, 500, 2000, 5);

        lag.set(200);
        controller.evaluate(); // change to BATCH
        controller.evaluate(); // still BATCH, no change
        controller.evaluate(); // still BATCH, no change

        assertThat(controller.modeChanges()).isEqualTo(1);
        assertThat(controller.currentMode()).isEqualTo(DegradationMode.BATCH);
    }

    @Test
    void forceModeShouldOverrideCurrentState() {
        AtomicLong lag = new AtomicLong(0);
        DegradationController controller = new DegradationController(
                lag::get, null, 100, 500, 2000, 5);

        controller.forceMode(DegradationMode.PRIORITY_DROP);
        assertThat(controller.currentMode()).isEqualTo(DegradationMode.PRIORITY_DROP);
        assertThat(controller.modeChanges()).isEqualTo(1);
    }

    @Test
    void shouldRejectInvalidSamplingFactor() {
        assertThatThrownBy(() -> new DegradationController(() -> 0, null, 100, 500, 2000, 0))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
