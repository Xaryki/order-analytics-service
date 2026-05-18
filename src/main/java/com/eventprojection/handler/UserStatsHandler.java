package com.eventprojection.handler;

import com.eventprojection.event.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;

public class UserStatsHandler implements ProjectionHandler {

    private static final Logger log = LoggerFactory.getLogger(UserStatsHandler.class);

    private static final String UPSERT_ON_CREATE = """
            INSERT INTO user_stats (user_id, total_orders, total_spent, cancelled, last_order_at)
            VALUES (?, 1, 0.00, 0, ?)
            ON CONFLICT (user_id) DO UPDATE
            SET total_orders = user_stats.total_orders + 1,
                last_order_at = EXCLUDED.last_order_at
            """;

    private static final String UPDATE_ON_CANCELLED = """
            UPDATE user_stats
            SET cancelled = cancelled + 1
            WHERE user_id = (SELECT user_id FROM orders_projection WHERE order_id = ?)
            """;

    private static final String UPDATE_ON_DELIVERED = """
            UPDATE user_stats
            SET total_spent = total_spent + (SELECT total_price FROM orders_projection WHERE order_id = ?)
            WHERE user_id = (SELECT user_id FROM orders_projection WHERE order_id = ?)
            """;

    @Override
    public boolean requiresAppliedPrimaryHandler() {
        return true;
    }

    @Override
    public boolean supports(DomainEvent event) {
        return event instanceof OrderCreated
                || event instanceof OrderCancelled
                || (event instanceof StatusChanged sc && "delivered".equals(sc.newStatus()));
    }

    @Override
    public HandleResult handle(DomainEvent event, Connection connection) throws SQLException {
        return switch (event) {
            case OrderCreated e -> handleOrderCreated(e, connection);
            case OrderCancelled e -> handleOrderCancelled(e, connection);
            case StatusChanged e when "delivered".equals(e.newStatus()) -> handleDelivered(e, connection);
            default -> HandleResult.IGNORED;
        };
    }

    private HandleResult handleOrderCreated(OrderCreated event, Connection connection) throws SQLException {
        int updatedRows;
        try (PreparedStatement ps = connection.prepareStatement(UPSERT_ON_CREATE)) {
            ps.setString(1, event.userId());
            ps.setTimestamp(2, Timestamp.from(event.timestamp()));
            updatedRows = ps.executeUpdate();
        }
        HandleResult result = updatedRows > 0 ? HandleResult.APPLIED : HandleResult.IGNORED;
        log.debug("User stats updated on order create: userId={}, result={}", event.userId(), result);
        return result;
    }

    private HandleResult handleOrderCancelled(OrderCancelled event, Connection connection) throws SQLException {
        int updatedRows;
        try (PreparedStatement ps = connection.prepareStatement(UPDATE_ON_CANCELLED)) {
            ps.setString(1, event.orderId());
            updatedRows = ps.executeUpdate();
        }
        HandleResult result = updatedRows > 0 ? HandleResult.APPLIED : HandleResult.IGNORED;
        log.debug("User stats updated on cancel: orderId={}, result={}", event.orderId(), result);
        return result;
    }

    private HandleResult handleDelivered(StatusChanged event, Connection connection) throws SQLException {
        int updatedRows;
        try (PreparedStatement ps = connection.prepareStatement(UPDATE_ON_DELIVERED)) {
            ps.setString(1, event.orderId());
            ps.setString(2, event.orderId());
            updatedRows = ps.executeUpdate();
        }
        HandleResult result = updatedRows > 0 ? HandleResult.APPLIED : HandleResult.IGNORED;
        log.debug("User stats updated on delivery: orderId={}, result={}", event.orderId(), result);
        return result;
    }
}
