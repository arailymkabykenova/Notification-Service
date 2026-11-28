package kz.highload.notification.delivery;

import kz.highload.notification.domain.Channel;

/** User opt-outs per category and channel. Production: PostgreSQL + Redis cache-aside (SIS #1). */
public interface PreferenceStore {

    boolean isEnabled(String userId, String category, Channel channel);
}
