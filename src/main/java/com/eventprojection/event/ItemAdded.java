package com.eventprojection.event;

import java.math.BigDecimal;
import java.time.Instant;

public record ItemAdded(
        String orderId,
        String itemName,
        BigDecimal price,
        int quantity,
        Instant timestamp
) implements DomainEvent {
}
