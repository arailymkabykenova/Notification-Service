package kz.highload.notification.core;

import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.UnaryOperator;
import kz.highload.notification.domain.Notification;

/** Mock of the Cassandra notification history table. */
public final class InMemoryNotificationRepository implements NotificationRepository {

    private final ConcurrentMap<String, Notification> notifications = new ConcurrentHashMap<>();

    @Override
    public void save(Notification notification) {
        notifications.put(notification.id(), notification);
    }

    @Override
    public Optional<Notification> findById(String id) {
        return Optional.ofNullable(notifications.get(id));
    }

    @Override
    public void update(String id, UnaryOperator<Notification> change) {
        notifications.computeIfPresent(id, (ignored, current) -> change.apply(current));
    }

    @Override
    public void delete(String id) {
        notifications.remove(id);
    }

    @Override
    public int count() {
        return notifications.size();
    }
}
