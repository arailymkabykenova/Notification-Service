package kz.highload.notification;

import java.time.Clock;
import java.util.EnumMap;
import java.util.Map;
import java.util.random.RandomGenerator;
import kz.highload.notification.core.InMemoryIdempotencyStore;
import kz.highload.notification.core.InMemoryNotificationQueue;
import kz.highload.notification.core.InMemoryNotificationRepository;
import kz.highload.notification.core.NotificationRepository;
import kz.highload.notification.core.NotificationService;
import kz.highload.notification.db.Databases;
import kz.highload.notification.db.DbConfig;
import kz.highload.notification.db.PgPreferenceStore;
import kz.highload.notification.delivery.ChannelSender;
import kz.highload.notification.delivery.DeadLetterQueue;
import kz.highload.notification.delivery.Dispatcher;
import kz.highload.notification.delivery.InMemoryPreferenceStore;
import kz.highload.notification.delivery.PreferenceStore;
import kz.highload.notification.delivery.SimulatedProvider;
import kz.highload.notification.domain.Channel;
import kz.highload.notification.transport.grpc.GrpcServer;
import kz.highload.notification.transport.rest.JsonCodec;
import kz.highload.notification.transport.rest.RestServer;

/**
 * Composition root: builds every component by hand (no DI framework, wiring is explicit)
 * and exposes ONE {@link NotificationService} through BOTH protocols.
 */
public final class NotificationNode implements AutoCloseable {

    private final NotificationRepository repository;
    private final Dispatcher dispatcher;
    private final RestServer restServer;
    private final GrpcServer grpcServer;
    private final Databases databases;   // null when running fully in memory (SIS #2 mode)

    private NotificationNode(NotificationRepository repository, Dispatcher dispatcher, RestServer restServer,
                             GrpcServer grpcServer, Databases databases) {
        this.repository = repository;
        this.dispatcher = dispatcher;
        this.restServer = restServer;
        this.grpcServer = grpcServer;
        this.databases = databases;
    }

    public static NotificationNode start(NodeConfig config) {
        Clock clock = Clock.systemUTC();
        var repository = new InMemoryNotificationRepository();
        var queue = new InMemoryNotificationQueue(config.queueCapacity());
        var service = new NotificationService(
                new InMemoryIdempotencyStore(config.idempotencyTtl(), clock), repository, queue, clock);

        var deadLetters = new DeadLetterQueue();
        Map<Channel, ChannelSender> senders = new EnumMap<>(Channel.class);
        for (Channel channel : Channel.values()) {
            var provider = new SimulatedProvider(
                    config.providerLatency(), config.providerFailureRate(), RandomGenerator.getDefault());
            senders.put(channel, new ChannelSender(channel, provider, repository, config.delivery(), deadLetters));
        }
        // SIS #3: -Dstorage=postgres plugs the PostgreSQL adapter into the SAME PreferenceStore port.
        // Nothing else changes: Dispatcher only knows the interface.
        Databases databases = "postgres".equals(System.getProperty("storage"))
                ? Databases.open(DbConfig.fromSystemProperties())
                : null;
        PreferenceStore preferences = databases != null
                ? new PgPreferenceStore(databases.reader())
                : new InMemoryPreferenceStore();
        var dispatcher = new Dispatcher(queue, repository, preferences, senders, deadLetters);
        if (config.deliveryEnabled()) {
            dispatcher.start();
        }

        var restServer = RestServer.start(config.restPort(), service, new JsonCodec());
        var grpcServer = GrpcServer.start(config.grpcPort(), service);
        return new NotificationNode(repository, dispatcher, restServer, grpcServer, databases);
    }

    public int restPort() {
        return restServer.port();
    }

    public int grpcPort() {
        return grpcServer.port();
    }

    public int storedNotifications() {
        return repository.count();
    }

    @Override
    public void close() {
        restServer.close();
        grpcServer.close();
        dispatcher.close();
        if (databases != null) {
            databases.close();
        }
    }
}
