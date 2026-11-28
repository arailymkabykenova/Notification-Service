package kz.highload.notification.db;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import javax.sql.DataSource;

/**
 * Notifications with {@code send_at} in the future (SIS #1: "Scheduler reads PG scheduled,
 * FOR UPDATE SKIP LOCKED"). Both operations WRITE, so both use {@link Databases#writer()}:
 * a replica is read-only and would reject them.
 */
public final class PgScheduleStore {

    /** Q6: the API stores a notification that must go out later. */
    static final String INSERT_SQL = """
            INSERT INTO scheduled_notification (user_id, template_id, channels, send_at)
            VALUES (?, ?, ARRAY['push'], ?)""";

    /**
     * Q5: the Scheduler takes up to N due notifications and marks them QUEUED in ONE statement.
     * FOR UPDATE locks the chosen rows; SKIP LOCKED lets a second Scheduler instance skip rows the first
     * one already holds, so several instances never pick the same notification and never wait on each other.
     * The {@code send_at} in the join keeps the UPDATE inside one partition after step 7 (partitioning).
     */
    static final String CLAIM_SQL = """
            WITH due AS (
                SELECT id, send_at FROM scheduled_notification
                WHERE status = 'PENDING' AND send_at <= now()
                ORDER BY send_at
                LIMIT ?
                FOR UPDATE SKIP LOCKED)
            UPDATE scheduled_notification s SET status = 'QUEUED'
            FROM due WHERE s.id = due.id AND s.send_at = due.send_at
            RETURNING s.id""";

    private final DataSource writer;

    public PgScheduleStore(DataSource writer) {
        this.writer = writer;
    }

    public void schedule(String userId, String templateId, Instant sendAt) {
        try (Connection c = writer.getConnection(); PreparedStatement st = c.prepareStatement(INSERT_SQL)) {
            st.setString(1, userId);
            st.setString(2, templateId);
            st.setTimestamp(3, Timestamp.from(sendAt));
            st.executeUpdate();
        } catch (SQLException e) {
            throw new IllegalStateException("Q6 schedule failed for " + userId, e);
        }
    }

    /** @return ids of the notifications this call now owns (to be put on the Kafka queue) */
    public List<Long> claimDue(int limit) {
        try (Connection c = writer.getConnection(); PreparedStatement st = c.prepareStatement(CLAIM_SQL)) {
            st.setInt(1, limit);
            try (ResultSet rs = st.executeQuery()) {
                List<Long> ids = new ArrayList<>();
                while (rs.next()) {
                    ids.add(rs.getLong(1));
                }
                return ids;
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Q5 claim failed", e);
        }
    }
}
