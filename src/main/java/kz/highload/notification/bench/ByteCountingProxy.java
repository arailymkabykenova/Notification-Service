package kz.highload.notification.bench;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Plain TCP relay between client and server that counts every byte in both directions.
 * This measures the REAL cost on the wire - body + HTTP headers + HTTP/2 framing - not just
 * the serialized body. Works for both protocols because it does not parse anything.
 */
final class ByteCountingProxy implements AutoCloseable {

    private static final int BUFFER_SIZE = 16 * 1024;

    private final ServerSocket listener;
    private final int targetPort;
    private final ExecutorService pumps = Executors.newVirtualThreadPerTaskExecutor();
    private final AtomicLong clientToServer = new AtomicLong();
    private final AtomicLong serverToClient = new AtomicLong();

    ByteCountingProxy(int targetPort) {
        this.targetPort = targetPort;
        try {
            this.listener = new ServerSocket(0);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        pumps.execute(this::acceptLoop);
    }

    int port() {
        return listener.getLocalPort();
    }

    long clientToServerBytes() {
        return clientToServer.get();
    }

    long serverToClientBytes() {
        return serverToClient.get();
    }

    void resetCounters() {
        clientToServer.set(0);
        serverToClient.set(0);
    }

    private void acceptLoop() {
        while (!listener.isClosed()) {
            try {
                Socket client = listener.accept();
                Socket server = new Socket();
                server.connect(new InetSocketAddress("localhost", targetPort));
                client.setTcpNoDelay(true);
                server.setTcpNoDelay(true);
                pumps.execute(() -> pump(client, server, clientToServer));
                pumps.execute(() -> pump(server, client, serverToClient));
            } catch (IOException closed) {
                return;
            }
        }
    }

    private static void pump(Socket from, Socket to, AtomicLong counter) {
        byte[] buffer = new byte[BUFFER_SIZE];
        try (InputStream in = from.getInputStream(); OutputStream out = to.getOutputStream()) {
            int read;
            while ((read = in.read(buffer)) != -1) {
                counter.addAndGet(read);
                out.write(buffer, 0, read);
                out.flush();
            }
        } catch (IOException connectionClosed) {
            // normal end of a proxied connection
        }
    }

    @Override
    public void close() {
        try {
            listener.close();
        } catch (IOException ignored) {
            // shutting down anyway
        }
        pumps.shutdownNow();
    }
}
