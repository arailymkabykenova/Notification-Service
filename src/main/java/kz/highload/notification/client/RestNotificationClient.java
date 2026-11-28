package kz.highload.notification.client;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.EnumMap;
import java.util.Locale;
import java.util.Map;
import kz.highload.notification.domain.Channel;
import kz.highload.notification.domain.NotificationRequest;
import kz.highload.notification.domain.NotificationStatus;
import kz.highload.notification.resilience.RetryExecutor;
import kz.highload.notification.resilience.TransientFailureException;
import kz.highload.notification.transport.rest.JsonCodec;
import kz.highload.notification.transport.rest.RestMapper;
import kz.highload.notification.transport.rest.dto.AcceptedBody;
import kz.highload.notification.transport.rest.dto.ErrorBody;
import kz.highload.notification.transport.rest.dto.NotificationBody;

/**
 * REST/JSON client on the JDK {@link HttpClient} (HTTP/1.1, keep-alive connection pool).
 *
 * <p>Timeouts: connect timeout + per-request timeout. Retries: network errors, timeouts,
 * 5xx and 429 are transient; other 4xx are permanent. Retry-After from the server is honoured.
 */
public final class RestNotificationClient implements NotificationClient {

    private static final String IDEMPOTENCY_HEADER = "Idempotency-Key";
    private static final String NOTIFICATIONS_PATH = "/v1/notifications";
    private static final int TOO_MANY_REQUESTS = 429;
    private static final int FIRST_SERVER_ERROR = 500;

    private final HttpClient http;
    private final URI baseUri;
    private final JsonCodec json;
    private final ClientConfig config;
    private final RetryExecutor retryExecutor;

    public RestNotificationClient(URI baseUri, ClientConfig config) {
        this.http = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(config.connectTimeout())
                .build();
        this.baseUri = baseUri;
        this.json = new JsonCodec();
        this.config = config;
        this.retryExecutor = new RetryExecutor(config.retryPolicy());
    }

    @Override
    public SendResult send(String idempotencyKey, NotificationRequest request) {
        // serialize once: every retry sends byte-for-byte the same body with the same key
        byte[] body = json.write(RestMapper.toBody(request));
        HttpRequest httpRequest = HttpRequest.newBuilder(baseUri.resolve(NOTIFICATIONS_PATH))
                .timeout(config.requestTimeout())
                .header("Content-Type", "application/json")
                .header(IDEMPOTENCY_HEADER, idempotencyKey)
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                .build();

        RetryExecutor.Attempted<AcceptedBody> outcome =
                retryExecutor.execute(() -> json.read(exchange(httpRequest), AcceptedBody.class));
        AcceptedBody accepted = outcome.value();
        return new SendResult(accepted.notificationId(), NotificationStatus.valueOf(accepted.status()),
                accepted.replayed(), outcome.attempts());
    }

    @Override
    public NotificationSnapshot get(String notificationId) {
        HttpRequest httpRequest = HttpRequest.newBuilder(baseUri.resolve(NOTIFICATIONS_PATH + "/" + notificationId))
                .timeout(config.requestTimeout())
                .GET()
                .build();
        // GET is naturally idempotent, so it is retried with the same policy
        NotificationBody body = retryExecutor
                .execute(() -> json.read(exchange(httpRequest), NotificationBody.class))
                .value();
        return toSnapshot(body);
    }

    @Override
    public String protocolName() {
        return "REST/JSON (HTTP/1.1)";
    }

    @Override
    public void close() {
        http.close();
    }

    /** One attempt: returns the body of a 2xx response or throws a transient / permanent error. */
    private byte[] exchange(HttpRequest request) {
        HttpResponse<byte[]> response = sendOnce(request);
        int status = response.statusCode();
        if (status / 100 == 2) {
            return response.body();
        }
        String message = errorMessage(response.body());
        if (status == TOO_MANY_REQUESTS || status >= FIRST_SERVER_ERROR) {
            throw new TransientFailureException("HTTP " + status + ": " + message, retryAfter(response), null);
        }
        throw new ApiException(String.valueOf(status), message);
    }

    private HttpResponse<byte[]> sendOnce(HttpRequest request) {
        try {
            return http.send(request, HttpResponse.BodyHandlers.ofByteArray());
        } catch (IOException networkOrTimeout) {
            // HttpTimeoutException, ConnectException, reset connection: the request MAY have
            // reached the server, which is exactly why the idempotency key is needed
            throw new TransientFailureException("network: " + networkOrTimeout, networkOrTimeout);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new TransientFailureException("interrupted", interrupted);
        }
    }

    private String errorMessage(byte[] body) {
        try {
            ErrorBody error = json.read(body, ErrorBody.class);
            boolean hasDetails = error.details() != null && !error.details().isEmpty();
            return hasDetails ? error.message() + " " + error.details() : error.message();
        } catch (JsonCodec.MalformedJsonException notJson) {
            return new String(body, StandardCharsets.UTF_8);
        }
    }

    private static Duration retryAfter(HttpResponse<byte[]> response) {
        return response.headers().firstValue("Retry-After")
                .map(Long::parseLong)
                .map(Duration::ofSeconds)
                .orElse(null);
    }

    private static NotificationSnapshot toSnapshot(NotificationBody body) {
        Map<Channel, NotificationStatus> deliveries = new EnumMap<>(Channel.class);
        body.deliveries().forEach((channel, status) -> deliveries.put(
                Channel.valueOf(channel.toUpperCase(Locale.ROOT)), NotificationStatus.valueOf(status)));
        return new NotificationSnapshot(body.notificationId(), NotificationStatus.valueOf(body.status()), deliveries);
    }
}
