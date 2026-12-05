package kz.highload.notification.transport.rest;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import java.io.IOException;
import java.io.OutputStream;
import java.util.List;
import kz.highload.notification.core.DependencyUnavailableException;
import kz.highload.notification.core.IdempotencyConflictException;
import kz.highload.notification.core.NotificationNotFoundException;
import kz.highload.notification.core.NotificationService;
import kz.highload.notification.core.QueueFullException;
import kz.highload.notification.core.ValidationException;
import kz.highload.notification.domain.AcceptResult;
import kz.highload.notification.transport.rest.dto.ErrorBody;
import kz.highload.notification.transport.rest.dto.SendNotificationBody;

final class NotificationHttpHandler implements HttpHandler {

    static final String BASE_PATH = "/v1/notifications";
    static final String IDEMPOTENCY_HEADER = "Idempotency-Key";
    private static final String RETRY_AFTER_SECONDS = "1";

    private final NotificationService service;
    private final JsonCodec json;

    NotificationHttpHandler(NotificationService service, JsonCodec json) {
        this.service = service;
        this.json = json;
    }

    @Override
    public void handle(HttpExchange exchange) throws IOException {
        try {
            route(exchange);
        } catch (RuntimeException unexpected) {
            respondError(exchange, 500, "internal_error", unexpected.getMessage(), List.of());
        } finally {
            exchange.close();
        }
    }

    private void route(HttpExchange exchange) throws IOException {
        String method = exchange.getRequestMethod();
        String path = exchange.getRequestURI().getPath();
        if ("POST".equals(method) && BASE_PATH.equals(path)) {
            handleSend(exchange);
        } else if ("GET".equals(method) && path.startsWith(BASE_PATH + "/")) {
            handleGet(exchange, path.substring(BASE_PATH.length() + 1));
        } else {
            respondError(exchange, 404, "not_found", "no route for " + method + " " + path, List.of());
        }
    }

    private void handleSend(HttpExchange exchange) throws IOException {
        String idempotencyKey = exchange.getRequestHeaders().getFirst(IDEMPOTENCY_HEADER);
        try {
            SendNotificationBody body = json.read(exchange.getRequestBody(), SendNotificationBody.class);
            AcceptResult result = service.accept(idempotencyKey, RestMapper.toDomain(body));
            respondJson(exchange, 202, RestMapper.toBody(result));
        } catch (JsonCodec.MalformedJsonException malformed) {
            respondError(exchange, 400, "malformed_json", malformed.getMessage(), List.of());
        } catch (ValidationException invalid) {
            respondError(exchange, 400, "validation_failed", "request is invalid", invalid.violations());
        } catch (IdempotencyConflictException conflict) {
            respondError(exchange, 409, "idempotency_conflict", conflict.getMessage(), List.of());
        } catch (QueueFullException overloaded) {
            exchange.getResponseHeaders().set("Retry-After", RETRY_AFTER_SECONDS);
            respondError(exchange, 503, "overloaded", overloaded.getMessage(), List.of());
        } catch (DependencyUnavailableException down) {
            // SIS #4: Redis / PostgreSQL / Kafka is down -> shed the request, the client retries later
            exchange.getResponseHeaders().set("Retry-After", RETRY_AFTER_SECONDS);
            respondError(exchange, 503, "dependency_unavailable", down.getMessage(), List.of());
        }
    }

    private void handleGet(HttpExchange exchange, String notificationId) throws IOException {
        try {
            respondJson(exchange, 200, RestMapper.toBody(service.get(notificationId)));
        } catch (NotificationNotFoundException missing) {
            respondError(exchange, 404, "not_found", missing.getMessage(), List.of());
        } catch (DependencyUnavailableException down) {
            exchange.getResponseHeaders().set("Retry-After", RETRY_AFTER_SECONDS);
            respondError(exchange, 503, "dependency_unavailable", down.getMessage(), List.of());
        }
    }

    private void respondError(HttpExchange exchange, int status, String code, String message, List<String> details)
            throws IOException {
        respondJson(exchange, status, new ErrorBody(code, message, details));
    }

    private void respondJson(HttpExchange exchange, int status, Object body) throws IOException {
        byte[] bytes = json.write(body);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        try (OutputStream out = exchange.getResponseBody()) {
            out.write(bytes);
        }
    }
}
