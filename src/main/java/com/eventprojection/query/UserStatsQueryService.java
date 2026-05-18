package com.eventprojection.query;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.Optional;

/**
 * Read-only запросы к витрине {@code user_stats}.
 */
public class UserStatsQueryService {

    private final DataSource dataSource;

    public UserStatsQueryService(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    public Optional<UserStatsView> findByUserId(String userId) throws SQLException {
        String sql = "SELECT user_id, total_orders, total_spent, cancelled, last_order_at " +
                "FROM user_stats WHERE user_id = ?";
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, userId);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) {
                    Timestamp lastOrderAt = rs.getTimestamp("last_order_at");
                    return Optional.of(new UserStatsView(
                            rs.getString("user_id"),
                            rs.getInt("total_orders"),
                            rs.getBigDecimal("total_spent"),
                            rs.getInt("cancelled"),
                            lastOrderAt != null ? lastOrderAt.toInstant() : null
                    ));
                }
                return Optional.empty();
            }
        }
    }
}
