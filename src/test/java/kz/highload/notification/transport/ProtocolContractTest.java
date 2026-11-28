package kz.highload.notification.transport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.net.URI;
import java.time.Clock;
import java.time.Duration;
import java.util.Set;
import java.util.stream.Stream;
import kz.highload.notification.client.ApiException;
import kz.highload.notification.client.ClientConfig;
import kz.highload.notification.client.GrpcNotificationClient;
import kz.highload.notification.client.NotificationClient;
import kz.highload.notification.client.RestNotificationClient;
import kz.highload.notification.client.SendResult;
import kz.highload.notification.core.InMemoryIdempotencyStore;
import kz.highload.notification.core.InMemoryNotificationRepository;
import kz.highload.notification.core.NotificationQueue;
import kz.highload.notification.core.NotificationService;
import kz.highload.notification.domain.Channel;
import kz.highload.notification.domain.NotificationStatus;
import kz.highload.notification.resilience.RetriesExhaustedException;
import kz.highload.notification.resilience.RetryPolicy;
import kz.highload.notification.testsupport.ScriptedQueue;
import kz.highload.notification.testsupport.TestRequests;
import kz.highload.notification.transport.grpc.GrpcServer;
import kz.highload.notification.transport.rest.JsonCodec;
import kz.highload.notification.transport.rest.RestServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

/**
 * The SAME behavioural contract checked over real sockets for BOTH protocols:
 * idempotency, timeouts and retries must work identically whether the caller uses REST or gRPC.
 */
class ProtocolContractTest {

    private static final RetryPolicy FAST_RETRIES = new RetryPolicy(3, Duration.ofMillis(20), Duration.ofMillis(100));
    /** Generous per-attempt timeout: a cold JVM on a slow laptop must not cause accidental retries. */
    private static final ClientConfig CLIENT =
            new ClientConfig(Duration.ofSeconds(1), Duration.ofSeconds(2), FAST_RETRIES);
    /** Short timeout, used only where a timeout is the point of the test. */
    private static final ClientConfig IMPATIENT_CLIENT =
            new ClientConfig(Duration.ofSeconds(1), Duration.ofMillis(500), FAST_RETRIES);
    private static final Duration SLOW_SERVER_DELAY = Duration.ofSeconds(2);

    private final InMemoryNotificationRepository repository = new InMemoryNotificationRepository();
    private RestServer restServer;
    private GrpcServer grpcServer;
    private NotificationClient client;

    enum Protocol { REST, GRPC }

    static Stream<Protocol> protocols() {
        return Stream.of(Protocol.REST, Protocol.GRPC);
    }

    private NotificationClient connect(Protocol protocol, NotificationQueue queue) {
        return connect(protocol, queue, CLIENT);
    }

    private NotificationClient connect(Protocol protocol, NotificationQueue queue, ClientConfig clientConfig) {
        Clock clock = Clock.systemUTC();
        var service = new NotificationService(
                new InMemoryIdempotencyStore(Duration.ofHours(1), clock), repository, queue, clock);
        if (protocol == Protocol.REST) {
            restServer = RestServer.start(0, service, new JsonCodec());
            client = new RestNotificationClient(URI.create("http://localhost:" + restServer.port()), clientConfig);
        } else {
            grpcServer = GrpcServer.start(0, service);
            client = new GrpcNotificationClient("localhost", grpcServer.port(), clientConfig);
        }
        return client;
    }

    @AfterEach
    void stop() {
        client.close();
        if (restServer != null) {
            restServer.close();
        }
        if (grpcServer != null) {
            grpcServer.close();
        }
    }

    @ParameterizedTest
    @MethodSource("protocols")
    void acceptsAndReturnsStatus(Protocol protocol) {
        NotificationClient api = connect(protocol, ScriptedQueue.healthy());

        SendResult result = api.send("order-9812-delivered", TestRequests.orderDelivered("u-1"));

        assertEquals(NotificationStatus.QUEUED, result.status());
        assertEquals(1, result.attempts());
        var snapshot = api.get(result.notificationId());
        assertEquals(NotificationStatus.QUEUED, snapshot.deliveries().get(Channel.PUSH));
    }

    @ParameterizedTest
    @MethodSource("protocols")
    void repeatedKeyIsReplayedNotDuplicated(Protocol protocol) {
        NotificationClient api = connect(protocol, ScriptedQueue.healthy());

        SendResult first = api.send("order-9812-delivered", TestRequests.orderDelivered("u-1"));
        SendResult second = api.send("order-9812-delivered", TestRequests.orderDelivered("u-1"));

        assertEquals(first.notificationId(), second.notificationId());
        assertFalse(first.replayed());
        assertTrue(second.replayed());
        assertEquals(1, repository.count());
    }

    @ParameterizedTest
    @MethodSource("protocols")
    void retriesOverloadWithSameKeyAndSucceeds(Protocol protocol) {
        NotificationClient api = connect(protocol, ScriptedQueue.rejectingFirst(2));

        SendResult result = api.send("otp-u1-001", TestRequests.orderDelivered("u-1"));

        assertEquals(3, result.attempts(), "two 503/UNAVAILABLE answers, third attempt wins");
        assertEquals(1, repository.count());
    }

    /**
     * The key scenario: the server DID accept attempt 1, but too slowly - the client timed out
     * and retried. Without the idempotency key the user would get the notification twice.
     */
    @ParameterizedTest
    @MethodSource("protocols")
    void timeoutThenRetryDoesNotCreateDuplicate(Protocol protocol) {
        NotificationClient api = connect(protocol, ScriptedQueue.slowOnFirst(1, SLOW_SERVER_DELAY), IMPATIENT_CLIENT);

        SendResult result = api.send("payment-77-ok", TestRequests.orderDelivered("u-1"));

        assertEquals(2, result.attempts(), "attempt 1 timed out after 500 ms");
        assertTrue(result.replayed(), "attempt 2 found the key stored by attempt 1");
        assertEquals(1, repository.count());
    }

    @ParameterizedTest
    @MethodSource("protocols")
    void permanentErrorsAreNotRetried(Protocol protocol) {
        NotificationClient api = connect(protocol, ScriptedQueue.healthy());
        var invalid = TestRequests.promo("u-1", Set.of());

        ApiException error = assertThrows(ApiException.class, () -> api.send("bad-1", invalid));

        String expectedCode = protocol == Protocol.REST ? "400" : "INVALID_ARGUMENT";
        assertEquals(expectedCode, error.code());
    }

    @ParameterizedTest
    @MethodSource("protocols")
    void reusedKeyWithOtherBodyIsConflict(Protocol protocol) {
        NotificationClient api = connect(protocol, ScriptedQueue.healthy());
        api.send("key-1", TestRequests.orderDelivered("u-1"));

        var sameKeyOtherUser = TestRequests.orderDelivered("u-2");

        ApiException error = assertThrows(ApiException.class, () -> api.send("key-1", sameKeyOtherUser));

        String expectedCode = protocol == Protocol.REST ? "409" : "ALREADY_EXISTS";
        assertEquals(expectedCode, error.code());
    }

    @ParameterizedTest
    @MethodSource("protocols")
    void givesUpWhenServerIsDown(Protocol protocol) {
        NotificationClient api = connect(protocol, ScriptedQueue.healthy());
        if (restServer != null) {
            restServer.close();
        }
        if (grpcServer != null) {
            grpcServer.close();
        }

        RetriesExhaustedException error = assertThrows(RetriesExhaustedException.class,
                () -> api.send("key-1", TestRequests.orderDelivered("u-1")));
        assertEquals(3, error.attempts());
    }
}
