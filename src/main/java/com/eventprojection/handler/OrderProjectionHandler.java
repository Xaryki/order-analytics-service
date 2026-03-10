package com.eventprojection.handler;

import com.eventprojection.event.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Timestamp;

/**
 * Handler проекции заказов: обрабатывает все 4 типа событий.
 * <p>
 * В ЛР 3 добавлена идемпотентность:
 * INSERT использует ON CONFLICT DO UPDATE с проверкой updated_at,
 * что гарантирует корректную обработку при повторной доставке события.
 */
public class OrderProjectionHandler implements ProjectionHandler {

    private static final Logger log = LoggerFactory.getLogger(OrderProjectionHandler.class);

    private static final String UPSERT_ORDER = """
            INSERT INTO orders_projection (order_id, user_id, items_count, total_price, status, created_at, updated_at)
            VALUES (?, ?, 0, 0.00, 'created', ?, ?)
            ON CONFLICT (order_id) DO UPDATE
            SET user_id = EXCLUDED.user_id,
                updated_at = EXCLUDED.updated_at
            WHERE orders_projection.updated_at < EXCLUDED.updated_at
            """;

    private static final String UPDATE_ITEM_ADDED = """
            UPDATE orders_projection
            SET items_count = items_count + ?, total_price = total_price + ?, updated_at = ?
            WHERE order_id = ? AND updated_at < ?
            """;

    private static final String UPDATE_STATUS = """
            UPDATE orders_projection
            SET status = ?, updated_at = ?
            WHERE order_id = ? AND updated_at < ?
            """;

    private static final String UPDATE_CANCELLED = """
            UPDATE orders_projection
            SET status = 'cancelled', updated_at = ?
            WHERE order_id = ? AND updated_at < ?
            """;

    @Override
    public boolean isPrimaryHandler() {
        return true;
    }

    @Override
    public boolean supports(DomainEvent event) {
        return true;
    }

    @Override
    public HandleResult handle(DomainEvent event, Connection connection) throws SQLException {
        return switch (event) {
            case OrderCreated e -> handleOrderCreated(e, connection);
            case ItemAdded e -> handleItemAdded(e, connection);
            case StatusChanged e -> handleStatusChanged(e, connection);
            case OrderCancelled e -> handleOrderCancelled(e, connection);
        };
    }

    private HandleResult handleOrderCreated(OrderCreated event, Connection connection) throws SQLException {
        int updatedRows;
        try (PreparedStatement ps = connection.prepareStatement(UPSERT_ORDER)) {
            ps.setString(1, event.orderId());
            ps.setString(2, event.userId());
            ps.setTimestamp(3, Timestamp.from(event.timestamp()));
            ps.setTimestamp(4, Timestamp.from(event.timestamp()));
            updatedRows = ps.executeUpdate();
        }
        HandleResult result = updatedRows > 0 ? HandleResult.APPLIED : HandleResult.IGNORED;
        log.debug("Order created: orderId={}, userId={}, result={}", event.orderId(), event.userId(), result);
        return result;
    }

    private HandleResult handleItemAdded(ItemAdded event, Connection connection) throws SQLException {
        int updatedRows;
        try (PreparedStatement ps = connection.prepareStatement(UPDATE_ITEM_ADDED)) {
            ps.setInt(1, event.quantity());
            ps.setBigDecimal(2, event.price().multiply(java.math.BigDecimal.valueOf(event.quantity())));
            ps.setTimestamp(3, Timestamp.from(event.timestamp()));
            ps.setString(4, event.orderId());
            ps.setTimestamp(5, Timestamp.from(event.timestamp()));
            updatedRows = ps.executeUpdate();
        }
        HandleResult result = updatedRows > 0 ? HandleResult.APPLIED : HandleResult.IGNORED;
        log.debug("Item added: orderId={}, item={}, qty={}, result={}",
                event.orderId(), event.itemName(), event.quantity(), result);
        return result;
    }

    private HandleResult handleStatusChanged(StatusChanged event, Connection connection) throws SQLException {
        int updatedRows;
        try (PreparedStatement ps = connection.prepareStatement(UPDATE_STATUS)) {
            ps.setString(1, event.newStatus());
            ps.setTimestamp(2, Timestamp.from(event.timestamp()));
            ps.setString(3, event.orderId());
            ps.setTimestamp(4, Timestamp.from(event.timestamp()));
            updatedRows = ps.executeUpdate();
        }
        HandleResult result = updatedRows > 0 ? HandleResult.APPLIED : HandleResult.IGNORED;
        log.debug("Status changed: orderId={}, newStatus={}, result={}",
                event.orderId(), event.newStatus(), result);
        return result;
    }

    private HandleResult handleOrderCancelled(OrderCancelled event, Connection connection) throws SQLException {
        int updatedRows;
        try (PreparedStatement ps = connection.prepareStatement(UPDATE_CANCELLED)) {
            ps.setTimestamp(1, Timestamp.from(event.timestamp()));
            ps.setString(2, event.orderId());
            ps.setTimestamp(3, Timestamp.from(event.timestamp()));
            updatedRows = ps.executeUpdate();
        }
        HandleResult result = updatedRows > 0 ? HandleResult.APPLIED : HandleResult.IGNORED;
        log.debug("Order cancelled: orderId={}, result={}", event.orderId(), result);
        return result;
    }
}
