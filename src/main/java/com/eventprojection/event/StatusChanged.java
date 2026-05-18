package com.eventprojection.event;

import java.time.Instant;

public record StatusChanged(
        String orderId,
        String newStatus,
        Instant timestamp
) implements DomainEvent {
}
