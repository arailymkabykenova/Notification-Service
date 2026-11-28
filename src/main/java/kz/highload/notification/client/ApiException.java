package kz.highload.notification.client;

/**
 * Permanent error returned by the server (REST 4xx / gRPC INVALID_ARGUMENT, ALREADY_EXISTS, NOT_FOUND).
 * Never retried: the same request would fail the same way.
 *
 * @see kz.highload.notification.resilience.TransientFailureException for retryable errors
 */
public class ApiException extends RuntimeException {

    private final String code;

    public ApiException(String code, String message) {
        super(code + ": " + message);
        this.code = code;
    }

    /** HTTP status ("400", "409") or gRPC status code ("INVALID_ARGUMENT"). */
    public String code() {
        return code;
    }
}
