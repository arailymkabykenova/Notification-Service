package kz.highload.notification.domain;

/**
 * HIGH = transactional (OTP, payment, order status), LOW = marketing.
 * They go to separate queues so a campaign never delays an OTP.
 */
public enum Priority {
    HIGH,
    LOW
}
