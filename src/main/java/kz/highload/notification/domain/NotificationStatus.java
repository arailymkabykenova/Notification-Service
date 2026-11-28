package kz.highload.notification.domain;

/**
 * Lifecycle from SIS #1: ACCEPTED -> QUEUED -> SENT -> DELIVERED,
 * side exits SKIPPED (user opted out) and FAILED (provider error after retries).
 */
public enum NotificationStatus {
    ACCEPTED,
    QUEUED,
    SENT,
    DELIVERED,
    SKIPPED,
    FAILED;

    public boolean isFinal() {
        return this == SENT || this == DELIVERED || this == SKIPPED || this == FAILED;
    }
}
