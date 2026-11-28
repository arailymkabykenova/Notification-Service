package kz.highload.notification.domain;

/** Delivery channel. In-app inbox is out of scope (see SIS #1). */
public enum Channel {
    PUSH,
    EMAIL,
    SMS
}
