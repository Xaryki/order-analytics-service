package com.eventprojection.query;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Read-DTO: одна строка витрины {@code orders_projection}, как её отдаёт HTTP API.
 */
public record OrderView(
        String orderId,
        String userId,
        int itemsCount,
        BigDecimal totalPrice,
        String status,
        Instant createdAt,
        Instant updatedAt
) {
}
