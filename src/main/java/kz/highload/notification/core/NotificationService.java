package kz.highload.notification.core;

import java.time.Clock;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import kz.highload.notification.domain.AcceptResult;
import kz.highload.notification.domain.Notification;
import kz.highload.notification.domain.NotificationRequest;
import kz.highload.notification.domain.NotificationStatus;

public final class NotificationService {

    private final IdempotencyStore idempotencyStore;
    private final NotificationRepository repository;
    private final NotificationQueue queue;
    private final RequestValidator validator;
    private final Clock clock;

    public NotificationService(
            IdempotencyStore idempotencyStore,
            NotificationRepository repository,
            NotificationQueue queue,
            Clock clock) {
        this.idempotencyStore = idempotencyStore;
        this.repository = repository;
        this.queue = queue;
        this.validator = new RequestValidator();
        this.clock = clock;
    }

    public AcceptResult accept(String idempotencyKey, NotificationRequest request) {
        Instant now = clock.instant();
        validator.validate(idempotencyKey, request, now);

        IdempotencyRecord candidate = new IdempotencyRecord(UUID.randomUUID().toString(), request);
        Optional<IdempotencyRecord> earlier = idempotencyStore.putIfAbsent(idempotencyKey, candidate);
        if (earlier.isPresent()) {
            return replay(idempotencyKey, earlier.get(), request);
        }
        return acceptNew(idempotencyKey, candidate, now);
    }

    public Notification get(String notificationId) {
        return repository.findById(notificationId)
                .orElseThrow(() -> new NotificationNotFoundException(notificationId));
    }

    private AcceptResult replay(String key, IdempotencyRecord earlier, NotificationRequest request) {
        if (!earlier.request().equals(request)) {
            throw new IdempotencyConflictException(key);
        }
        // the first request may still be in progress; ACCEPTED is the honest status then
        NotificationStatus status = repository.findById(earlier.notificationId())
                .map(Notification::status)
                .orElse(NotificationStatus.ACCEPTED);
        return new AcceptResult(earlier.notificationId(), status, true);
    }

    private AcceptResult acceptNew(String key, IdempotencyRecord candidate, Instant now) {
        String id = candidate.notificationId();
        NotificationRequest request = candidate.request();
        repository.save(Notification.accepted(id, request, now));

        Instant readyAt = request.isScheduledAfter(now) ? request.sendAt() : now;
        if (!queue.offer(new QueuedNotification(id, request.priority(), readyAt))) {
            // roll back so the client's retry (same key) is treated as a NEW request, not a replay
            repository.delete(id);
            idempotencyStore.remove(key, candidate);
            throw new QueueFullException();
        }
        repository.update(id, Notification::queued);
        return new AcceptResult(id, NotificationStatus.QUEUED, false);
    }
}
