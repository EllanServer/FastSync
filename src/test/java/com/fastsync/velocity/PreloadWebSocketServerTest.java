package com.fastsync.velocity;

import com.fastsync.preload.PreloadProtocol;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.LoggerFactory;

import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PreloadWebSocketServerTest {

    private static final String SECRET = "0123456789abcdef0123456789abcdef";

    @TempDir
    Path dataDirectory;

    @Test
    void authenticatesBackendAndDeliversBinaryProtocolFrame() throws Exception {
        int port = freePort();
        Files.writeString(dataDirectory.resolve("proxy-config.yml"), """
            preload:
              enabled: true
              bind-host: "127.0.0.1"
              port: %d
              path: "/fastsync/preload"
              cluster-id: "test-cluster"
              shared-secret: "%s"
              timeout-ms: 5000
            """.formatted(port, SECRET));
        ProxyConfig config = new ProxyConfig(dataDirectory, LoggerFactory.getLogger("preload-test"));
        config.load();

        CountDownLatch received = new CountDownLatch(1);
        AtomicReference<PreloadProtocol.Message> delivered = new AtomicReference<>();
        PreloadWebSocketServer server = new PreloadWebSocketServer(
            config, LoggerFactory.getLogger("preload-test"), new PreloadWebSocketServer.Listener() {
                @Override
                public void onMessage(String serverName, PreloadProtocol.Message message) {
                    assertEquals("backend-a", serverName);
                    delivered.set(message);
                    received.countDown();
                }

                @Override
                public void onDisconnected(String serverName) {}
            });

        WebSocket client = null;
        try {
            server.start();
            client = HttpClient.newHttpClient().newWebSocketBuilder()
                .header("Authorization", "Bearer " + SECRET)
                .header("X-FastSync-Server", "backend-a")
                .header("X-FastSync-Cluster", "test-cluster")
                .buildAsync(URI.create("ws://127.0.0.1:" + port + "/fastsync/preload"),
                    new RequestingListener()).join();

            PreloadProtocol.Message response = new PreloadProtocol.Message(
                PreloadProtocol.SOURCE_RESULT, UUID.randomUUID(), UUID.randomUUID(),
                "backend-a", "backend-b", System.currentTimeMillis() + 5000,
                true, 8, 0, 0, "READY", "saved");
            client.sendBinary(ByteBuffer.wrap(PreloadProtocol.encode(response)), true).join();

            assertTrue(received.await(5, TimeUnit.SECONDS));
            assertEquals(response, delivered.get());
        } finally {
            if (client != null) client.sendClose(WebSocket.NORMAL_CLOSURE, "test complete").join();
            server.close();
        }
    }

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static final class RequestingListener implements WebSocket.Listener {
        @Override
        public void onOpen(WebSocket webSocket) {
            webSocket.request(1);
        }

        @Override
        public CompletionStage<?> onBinary(WebSocket webSocket, ByteBuffer data, boolean last) {
            webSocket.request(1);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
            return CompletableFuture.completedFuture(null);
        }
    }
}
