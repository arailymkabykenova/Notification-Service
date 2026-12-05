package kz.highload.notification.db;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.Optional;
import java.util.function.UnaryOperator;
import javax.sql.DataSource;
import kz.highload.notification.core.DependencyUnavailableException;
import kz.highload.notification.core.NotificationRepository;
import kz.highload.notification.domain.Notification;
import kz.highload.notification.domain.NotificationStatus;
import kz.highload.notification.storage.NotificationJson;

/**
 * SIS #4: notifications in PostgreSQL (table {@code notification}, db/06_sis4_schema.sql), shared by all pods.
 *
 * <p>Every statement goes to the PRIMARY ({@code Databases.writer()}), reads included: the worker reads a
 * notification milliseconds after the API wrote it, and a client GETs its status right after the POST.
 * A replica a few ms behind would answer "not found" (read-your-writes, SIS #3).
 *
 * <p>{@link #update} keeps the contract of the port: read-modify-write is ATOMIC. Two channel senders of the
 * same notification (PUSH and EMAIL on different threads, maybe different pods) update the same row;
 * {@code SELECT ... FOR UPDATE} locks the row, so the second waits and then sees the first one's change.
 * Without the lock both would read the old row and the last writer would erase the other's result
 * (lost update, lecture 6).
 */
public final class PgNotificationRepository implements NotificationRepository {

    private static final String INSERT = """
            INSERT INTO notification (id, user_id, request, status, deliveries, created_at)
            VALUES (?, ?, ?::jsonb, ?, ?::jsonb, ?)""";
    private static final String SELECT = """
            SELECT id, request, status, deliveries, created_at FROM notification WHERE id = ?""";
    private static final String SELECT_FOR_UPDATE = SELECT + " FOR UPDATE";
    private static final String UPDATE = """
            UPDATE notification SET status = ?, deliveries = ?::jsonb, updated_at = now() WHERE id = ?""";

    private final DataSource primary;

    public PgNotificationRepository(DataSource primary) {
        this.primary = primary;
    }

    @Override
    public void save(Notification n) {
        try (Connection c = primary.getConnection(); PreparedStatement st = c.prepareStatement(INSERT)) {
            st.setString(1, n.id());
            st.setString(2, n.request().userId());
            st.setString(3, NotificationJson.request(n.request()));
            st.setString(4, n.status().name());
            st.setString(5, NotificationJson.deliveries(n.deliveries()));
            st.setTimestamp(6, Timestamp.from(n.createdAt()));
            st.executeUpdate();
        } catch (SQLException e) {
            throw new DependencyUnavailableException("postgresql", e);
        }
    }

    @Override
    public Optional<Notification> findById(String id) {
        try (Connection c = primary.getConnection(); PreparedStatement st = c.prepareStatement(SELECT)) {
            st.setString(1, id);
            try (ResultSet rs = st.executeQuery()) {
                return rs.next() ? Optional.of(map(rs)) : Optional.empty();
            }
        } catch (SQLException e) {
            throw new DependencyUnavailableException("postgresql", e);
        }
    }

    @Override
    public void update(String id, UnaryOperator<Notification> change) {
        try (Connection c = primary.getConnection()) {
            c.setAutoCommit(false);                          // one transaction: lock, read, write, commit
            try {
                Optional<Notification> current;
                try (PreparedStatement st = c.prepareStatement(SELECT_FOR_UPDATE)) {
                    st.setString(1, id);
                    try (ResultSet rs = st.executeQuery()) {
                        current = rs.next() ? Optional.of(map(rs)) : Optional.empty();
                    }
                }
                if (current.isPresent()) {
                    Notification next = change.apply(current.get());
                    try (PreparedStatement st = c.prepareStatement(UPDATE)) {
                        st.setString(1, next.status().name());
                        st.setString(2, NotificationJson.deliveries(next.deliveries()));
                        st.setString(3, id);
                        st.executeUpdate();
                    }
                }
                c.commit();
            } catch (SQLException | RuntimeException e) {
                c.rollback();
                throw e;
            } finally {
                c.setAutoCommit(true);                       // the connection goes back to the pool clean
            }
        } catch (SQLException e) {
            throw new DependencyUnavailableException("postgresql", e);
        }
    }

    @Override
    public void delete(String id) {
        try (Connection c = primary.getConnection();
             PreparedStatement st = c.prepareStatement("DELETE FROM notification WHERE id = ?")) {
            st.setString(1, id);
            st.executeUpdate();
        } catch (SQLException e) {
            throw new DependencyUnavailableException("postgresql", e);
        }
    }

    @Override
    public int count() {
        try (Connection c = primary.getConnection();
             PreparedStatement st = c.prepareStatement("SELECT count(*) FROM notification");
             ResultSet rs = st.executeQuery()) {
            rs.next();
            return rs.getInt(1);
        } catch (SQLException e) {
            throw new DependencyUnavailableException("postgresql", e);
        }
    }

    private static Notification map(ResultSet rs) throws SQLException {
        return new Notification(
                rs.getString("id"),
                NotificationJson.request(rs.getString("request")),
                NotificationStatus.valueOf(rs.getString("status")),
                NotificationJson.deliveries(rs.getString("deliveries")),
                rs.getTimestamp("created_at").toInstant());
    }
}
