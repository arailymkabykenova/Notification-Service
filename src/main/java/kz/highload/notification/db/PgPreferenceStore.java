package kz.highload.notification.db;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Locale;
import javax.sql.DataSource;
import kz.highload.notification.delivery.PreferenceStore;
import kz.highload.notification.domain.Channel;

/**
 * PostgreSQL adapter for the {@link PreferenceStore} port (query Q3).
 *
 * <p>Before SIS #3 the Dispatcher used {@code InMemoryPreferenceStore}. It still calls the same method
 * {@code isEnabled(...)}; only {@code NotificationNode} decides which implementation it gets.
 *
 * <p>Reads go to {@link Databases#reader()}: a preference changed a few milliseconds ago and not yet
 * replicated is acceptable (SIS #1: "on cache miss: read replica").
 */
public final class PgPreferenceStore implements PreferenceStore {

    static final String SQL = """
            SELECT enabled FROM preference
            WHERE user_id = ? AND category = ? AND channel = ?""";

    private final DataSource reader;

    public PgPreferenceStore(DataSource reader) {
        this.reader = reader;
    }

    @Override
    public boolean isEnabled(String userId, String category, Channel channel) {
        // try-with-resources: close() returns the connection to the pool even if the query throws
        try (Connection connection = reader.getConnection();
             PreparedStatement statement = connection.prepareStatement(SQL)) {
            statement.setString(1, userId);                       // "?" placeholders: no SQL injection,
            statement.setString(2, category);                     // and the server can reuse the plan
            statement.setString(3, channel.name().toLowerCase(Locale.ROOT));
            try (ResultSet row = statement.executeQuery()) {
                return !row.next() || row.getBoolean("enabled"); // no row = user never opted out = enabled
            }
        } catch (SQLException e) {
            throw new IllegalStateException("cannot read preferences of " + userId, e);
        }
    }
}
