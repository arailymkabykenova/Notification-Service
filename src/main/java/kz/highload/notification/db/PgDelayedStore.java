package kz.highload.notification.db;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import javax.sql.DataSource;
import kz.highload.notification.core.DependencyUnavailableException;

/**
 * Notifications with {@code send_at} in the future (table {@code delayed_notification}).
 * Kafka delivers messages as soon as possible and has no "deliver at 10:00", so they wait here.
 */
public final class PgDelayedStore {

    private static final String INSERT =
            "INSERT INTO delayed_notification (notification_id, send_at) VALUES (?, ?) ON CONFLICT DO NOTHING";

    /** Same pattern as SIS #3 Q5: several worker pods run this at once and never take the same row. */
    private static final String CLAIM = """
            SELECT notification_id FROM delayed_notification
            WHERE status = 'PENDING' AND send_at <= now()
            ORDER BY send_at
            LIMIT ?
            FOR UPDATE SKIP LOCKED""";
    private static final String MARK = "UPDATE delayed_notification SET status = 'RELEASED' WHERE notification_id = ?";

    private final DataSource primary;

    public PgDelayedStore(DataSource primary) {
        this.primary = primary;
    }

    public void schedule(String notificationId, Instant sendAt) {
        try (Connection c = primary.getConnection(); PreparedStatement st = c.prepareStatement(INSERT)) {
            st.setString(1, notificationId);
            st.setTimestamp(2, Timestamp.from(sendAt));
            st.executeUpdate();
        } catch (SQLException e) {
            throw new DependencyUnavailableException("postgresql", e);
        }
    }

    /**
     * Claims up to {@code limit} due notifications, hands each id to {@code release} (which publishes it to
     * Kafka and throws if that fails), and marks them RELEASED — all in ONE transaction.
     * If publishing fails the transaction rolls back and the rows are claimed again next time:
     * at-least-once, never lost.
     *
     * @return how many were released
     */
    public int releaseDue(int limit, Consumer<String> release) {
        try (Connection c = primary.getConnection()) {
            c.setAutoCommit(false);
            try {
                List<String> due = new ArrayList<>();
                try (PreparedStatement st = c.prepareStatement(CLAIM)) {
                    st.setInt(1, limit);
                    try (ResultSet rs = st.executeQuery()) {
                        while (rs.next()) {
                            due.add(rs.getString(1));
                        }
                    }
                }
                for (String id : due) {
                    release.accept(id);
                    try (PreparedStatement st = c.prepareStatement(MARK)) {
                        st.setString(1, id);
                        st.executeUpdate();
                    }
                }
                c.commit();
                return due.size();
            } catch (SQLException | RuntimeException e) {
                c.rollback();
                throw e;
            } finally {
                c.setAutoCommit(true);
            }
        } catch (SQLException e) {
            throw new DependencyUnavailableException("postgresql", e);
        }
    }
}
