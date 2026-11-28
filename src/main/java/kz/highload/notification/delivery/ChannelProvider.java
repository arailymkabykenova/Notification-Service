package kz.highload.notification.delivery;

/**
 * External provider for one channel: APNs/FCM for push, Amazon SES for email, Twilio for SMS.
 * Implementations throw {@link kz.highload.notification.resilience.TransientFailureException}
 * for errors worth retrying (5xx, 429, timeouts).
 */
@FunctionalInterface
public interface ChannelProvider {

    void send(DeliveryMessage message);
}
