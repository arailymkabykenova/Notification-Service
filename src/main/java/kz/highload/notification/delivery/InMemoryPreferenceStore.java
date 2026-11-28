package kz.highload.notification.delivery;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import kz.highload.notification.domain.Channel;

/** Everything is enabled unless the user explicitly opted out. */
public final class InMemoryPreferenceStore implements PreferenceStore {

    private final Set<OptOut> optOuts = ConcurrentHashMap.newKeySet();

    public void optOut(String userId, String category, Channel channel) {
        optOuts.add(new OptOut(userId, category, channel));
    }

    @Override
    public boolean isEnabled(String userId, String category, Channel channel) {
        return !optOuts.contains(new OptOut(userId, category, channel));
    }

    private record OptOut(String userId, String category, Channel channel) {
    }
}
