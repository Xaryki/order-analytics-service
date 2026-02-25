package com.eventprojection.event;

import java.time.Instant;

public sealed interface DomainEvent permits OrderCreated, ItemAdded, StatusChanged, OrderCancelled {

    String orderId();

    Instant timestamp();
}
