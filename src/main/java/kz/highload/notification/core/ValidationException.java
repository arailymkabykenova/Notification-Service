package kz.highload.notification.core;

import java.util.List;

/** Request is malformed. Permanent: REST 400 / gRPC INVALID_ARGUMENT, never retried. */
public class ValidationException extends RuntimeException {

    private final List<String> violations;

    public ValidationException(List<String> violations) {
        super(String.join("; ", violations));
        this.violations = List.copyOf(violations);
    }

    public List<String> violations() {
        return violations;
    }
}
