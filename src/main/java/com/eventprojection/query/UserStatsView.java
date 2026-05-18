package com.eventprojection.query;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Read-DTO: одна строка витрины {@code user_stats}.
 */
public record UserStatsView(
        String userId,
        int totalOrders,
        BigDecimal totalSpent,
        int cancelled,
        Instant lastOrderAt
) {
}
