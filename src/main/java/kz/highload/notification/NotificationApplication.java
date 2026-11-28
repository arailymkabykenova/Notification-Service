package kz.highload.notification;

import java.util.concurrent.CountDownLatch;
import java.util.logging.Logger;

/** Starts one node: REST on :8080, gRPC on :9090. Stop with Ctrl+C. */
public final class NotificationApplication {

    private static final Logger LOG = Logger.getLogger(NotificationApplication.class.getName());

    private NotificationApplication() {
    }

    public static void main(String[] args) throws InterruptedException {
        NotificationNode node = NotificationNode.start(NodeConfig.defaults());
        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            node.close();
            stopped.countDown();
        }));
        LOG.info(() -> "REST/JSON on http://localhost:" + node.restPort() + "/v1/notifications, "
                + "gRPC on localhost:" + node.grpcPort());
        stopped.await();
    }
}
