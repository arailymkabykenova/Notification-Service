package kz.highload.notification.delivery;

import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import kz.highload.notification.domain.Channel;

/**
 * Deliveries that failed after all retries. Production: a Kafka DLQ topic + alert.
 * Kept separately so one poison message never blocks the rest of the stream.
 */
public final class DeadLetterQueue {

    private final ConcurrentLinkedQueue<DeadLetter> letters = new ConcurrentLinkedQueue<>();

    public void add(DeadLetter letter) {
        letters.add(letter);
    }

    public List<DeadLetter> snapshot() {
        return List.copyOf(letters);
    }

    public record DeadLetter(String notificationId, Channel channel, String reason) {
    }
}
