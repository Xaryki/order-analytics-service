package com.eventprojection.event;

import java.time.Instant;

public record OrderCancelled(
        String orderId,
        String reason,
        Instant timestamp
) implements DomainEvent {
}
