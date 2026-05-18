package com.eventprojection.event;

import java.time.Instant;

public record OrderCreated(
        String orderId,
        String userId,
        Instant timestamp
) implements DomainEvent {
}
