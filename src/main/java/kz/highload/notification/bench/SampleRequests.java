package kz.highload.notification.bench;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import kz.highload.notification.domain.Channel;
import kz.highload.notification.domain.NotificationRequest;
import kz.highload.notification.domain.Priority;

/** Realistic payloads from the SIS #1 use cases. */
final class SampleRequests {

    private static final int LARGE_PARAM_COUNT = 15;

    private SampleRequests() {
    }

    /** The common case (~90% of traffic): an order status push, 3 short params. */
    static NotificationRequest typical(long sequence) {
        Map<String, String> params = new LinkedHashMap<>();
        params.put("order_id", String.valueOf(100_000 + sequence));
        params.put("courier_name", "Aidar");
        params.put("eta_minutes", "12");
        return new NotificationRequest("user-" + sequence, "order_status", "order_delivered",
                params, Set.of(Channel.PUSH), Priority.HIGH, null);
    }

    /** Upper bound: a marketing message on all channels with many personalisation params. */
    static NotificationRequest large(long sequence) {
        Map<String, String> params = new LinkedHashMap<>();
        for (int i = 0; i < LARGE_PARAM_COUNT; i++) {
            params.put("param_" + i, "personalised value number " + i + " for user " + sequence);
        }
        return new NotificationRequest("user-" + sequence, "promo", "black_friday_2026",
                params, Set.of(Channel.PUSH, Channel.EMAIL, Channel.SMS), Priority.LOW, null);
    }
}
