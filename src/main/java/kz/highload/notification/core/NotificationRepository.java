package kz.highload.notification.core;

import java.util.Optional;
import java.util.function.UnaryOperator;
import kz.highload.notification.domain.Notification;

/**
 * Notification history. Production: Cassandra, partition key user_id, TTL 30 days (SIS #1).
 * Here: {@link InMemoryNotificationRepository}.
 */
public interface NotificationRepository {

    void save(Notification notification);

    Optional<Notification> findById(String id);

    /** Atomic read-modify-write of one notification; no-op if it does not exist. */
    void update(String id, UnaryOperator<Notification> change);

    void delete(String id);

    int count();
}
