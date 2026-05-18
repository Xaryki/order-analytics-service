package com.eventprojection.query;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Read-only запросы к витрине {@code orders_projection}.
 */
public class OrderQueryService {

    private final DataSource dataSource;

    public OrderQueryService(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    public Optional<OrderView> findById(String orderId) throws SQLException {
        String sql = "SELECT order_id, user_id, items_count, total_price, status, " +
                "created_at, updated_at FROM orders_projection WHERE order_id = ?";
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, orderId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    return Optional.of(map(rs));
                }
                return Optional.empty();
            }
        }
    }

    /**
     * Возвращает заказы с опциональной фильтрацией по статусу и/или пользователю.
     * Оба параметра могут быть {@code null} — в этом случае фильтр не применяется.
     */
    public List<OrderView> list(String statusFilter, String userFilter, int limit) throws SQLException {
        StringBuilder sql = new StringBuilder(
                "SELECT order_id, user_id, items_count, total_price, status, " +
                        "created_at, updated_at FROM orders_projection WHERE 1=1");
        List<Object> params = new ArrayList<>();
        if (statusFilter != null) {
            sql.append(" AND status = ?");
            params.add(statusFilter);
        }
        if (userFilter != null) {
            sql.append(" AND user_id = ?");
            params.add(userFilter);
        }
        sql.append(" ORDER BY created_at DESC LIMIT ?");
        params.add(limit);

        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql.toString())) {
            for (int i = 0; i < params.size(); i++) {
                ps.setObject(i + 1, params.get(i));
            }
            try (ResultSet rs = ps.executeQuery()) {
                List<OrderView> out = new ArrayList<>();
                while (rs.next()) {
                    out.add(map(rs));
                }
                return out;
            }
        }
    }

    private OrderView map(ResultSet rs) throws SQLException {
        Timestamp createdAt = rs.getTimestamp("created_at");
        Timestamp updatedAt = rs.getTimestamp("updated_at");
        return new OrderView(
                rs.getString("order_id"),
                rs.getString("user_id"),
                rs.getInt("items_count"),
                rs.getBigDecimal("total_price"),
                rs.getString("status"),
                createdAt != null ? createdAt.toInstant() : null,
                updatedAt != null ? updatedAt.toInstant() : null
        );
    }
}
