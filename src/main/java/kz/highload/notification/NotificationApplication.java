package kz.highload.notification;

import java.util.concurrent.CountDownLatch;
import java.util.logging.Logger;
import kz.highload.notification.scale.ScaleOutConfig;
import kz.highload.notification.scale.ScaleOutNode;

/**
 * Starts one node. Stop with Ctrl+C (or SIGTERM from Kubernetes).
 * <ul>
 *   <li>no APP_MODE (SIS #2/#3): everything in one JVM, REST :8080, gRPC :9090</li>
 *   <li>APP_MODE=api | worker (SIS #4): one tier of the scaled-out service, see {@link ScaleOutNode}</li>
 * </ul>
 */
public final class NotificationApplication {

    private static final Logger LOG = Logger.getLogger(NotificationApplication.class.getName());

    private NotificationApplication() {
    }

    public static void main(String[] args) throws InterruptedException {
        String mode = System.getenv("APP_MODE");
        if ("api".equals(mode) || "worker".equals(mode)) {
            runScaledOut();
            return;
        }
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

    private static void runScaledOut() throws InterruptedException {
        ScaleOutNode node = ScaleOutNode.start(ScaleOutConfig.fromEnvironment());
        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {   // SIGTERM -> graceful shutdown
            node.close();
            stopped.countDown();
        }));
        stopped.await();
    }
}
