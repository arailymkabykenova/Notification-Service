package kz.highload.notification.delivery;

import java.time.Duration;
import java.util.Map;
import kz.highload.notification.core.NotificationQueue;
import kz.highload.notification.core.NotificationRepository;
import kz.highload.notification.core.QueuedNotification;
import kz.highload.notification.domain.Channel;
import kz.highload.notification.domain.Notification;
import kz.highload.notification.domain.NotificationStatus;
import kz.highload.notification.domain.Priority;

/**
 * Reads the priority queue (HIGH first), applies user preferences and fans the
 * notification out to one {@link ChannelSender} per requested channel.
 * Transactional (HIGH) notifications such as OTP ignore opt-outs.
 */
public final class Dispatcher implements AutoCloseable {

    private static final Duration IDLE_POLL = Duration.ofMillis(20);

    private final NotificationQueue queue;
    private final NotificationRepository repository;
    private final PreferenceStore preferences;
    private final Map<Channel, ChannelSender> senders;
    private final DeadLetterQueue deadLetters;
    private final Thread loop;

    public Dispatcher(
            NotificationQueue queue,
            NotificationRepository repository,
            PreferenceStore preferences,
            Map<Channel, ChannelSender> senders,
            DeadLetterQueue deadLetters) {
        this.queue = queue;
        this.repository = repository;
        this.preferences = preferences;
        this.senders = Map.copyOf(senders);
        this.deadLetters = deadLetters;
        this.loop = Thread.ofPlatform().name("dispatcher").daemon().unstarted(this::runLoop);
    }

    public void start() {
        senders.values().forEach(ChannelSender::start);
        loop.start();
    }

    private void runLoop() {
        try {
            while (!Thread.currentThread().isInterrupted()) {
                queue.poll(IDLE_POLL).ifPresent(this::dispatch);
            }
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
        }
    }

    private void dispatch(QueuedNotification item) {
        repository.findById(item.notificationId()).ifPresent(notification ->
                notification.request().channels().forEach(channel -> route(notification, channel)));
    }

    private void route(Notification notification, Channel channel) {
        if (!isAllowedByUser(notification, channel)) {
            record(notification, channel, NotificationStatus.SKIPPED);
            return;
        }
        if (!senders.get(channel).submit(notification.id())) {
            deadLetters.add(new DeadLetterQueue.DeadLetter(notification.id(), channel, "channel buffer full"));
            record(notification, channel, NotificationStatus.FAILED);
        }
    }

    private boolean isAllowedByUser(Notification notification, Channel channel) {
        var request = notification.request();
        return request.priority() == Priority.HIGH
                || preferences.isEnabled(request.userId(), request.category(), channel);
    }

    private void record(Notification notification, Channel channel, NotificationStatus status) {
        repository.update(notification.id(), current -> current.withDelivery(channel, status));
    }

    @Override
    public void close() {
        loop.interrupt();
        senders.values().forEach(ChannelSender::close);
    }
}
