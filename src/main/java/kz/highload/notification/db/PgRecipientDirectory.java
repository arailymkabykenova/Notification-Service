package kz.highload.notification.db;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import javax.sql.DataSource;

/**
 * The other look-ups the Dispatcher needs before it can send one notification (SIS #1 "Dispatcher: prefs,
 * template, fan-out"): who the user is (Q1), where to push (Q2), what text to send (Q4).
 * All are reads, so they use {@link Databases#reader()}.
 */
public final class PgRecipientDirectory {

    /** Q1: by primary key, fast from the very first version. */
    static final String CONTACT_SQL = """
            SELECT email, phone, locale, timezone FROM app_user WHERE user_id = ?""";

    /** Q2: no index on device.user_id in the naive schema -> Seq Scan over every device. */
    static final String TOKENS_SQL = """
            SELECT platform, push_token FROM device WHERE user_id = ? AND active""";

    /** Q4: a 450-row table; an index barely matters here (see the report). */
    static final String TEMPLATE_SQL = """
            SELECT body FROM template WHERE template_id = ? AND channel = ? AND locale = ?""";

    public record Contact(String email, String phone, String locale, String timezone) {
    }

    public record PushTarget(String platform, String pushToken) {
    }

    private final DataSource reader;

    public PgRecipientDirectory(DataSource reader) {
        this.reader = reader;
    }

    public Optional<Contact> contact(String userId) {
        try (Connection c = reader.getConnection(); PreparedStatement st = c.prepareStatement(CONTACT_SQL)) {
            st.setString(1, userId);
            try (ResultSet rs = st.executeQuery()) {
                return rs.next()
                        ? Optional.of(new Contact(rs.getString(1), rs.getString(2), rs.getString(3), rs.getString(4)))
                        : Optional.empty();
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Q1 contact failed for " + userId, e);
        }
    }

    public List<PushTarget> pushTargets(String userId) {
        try (Connection c = reader.getConnection(); PreparedStatement st = c.prepareStatement(TOKENS_SQL)) {
            st.setString(1, userId);
            try (ResultSet rs = st.executeQuery()) {
                List<PushTarget> targets = new ArrayList<>();
                while (rs.next()) {
                    targets.add(new PushTarget(rs.getString(1), rs.getString(2)));
                }
                return targets;
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Q2 push tokens failed for " + userId, e);
        }
    }

    public Optional<String> templateBody(String templateId, String channel, String locale) {
        try (Connection c = reader.getConnection(); PreparedStatement st = c.prepareStatement(TEMPLATE_SQL)) {
            st.setString(1, templateId);
            st.setString(2, channel);
            st.setString(3, locale);
            try (ResultSet rs = st.executeQuery()) {
                return rs.next() ? Optional.of(rs.getString(1)) : Optional.empty();
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Q4 template failed for " + templateId, e);
        }
    }
}
