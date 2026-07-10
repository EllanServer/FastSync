package com.fastsync.preload;

import com.fastsync.config.ConfigManager;

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Outbound backend WebSocket client. No player connection is used as a carrier. */
public final class PreloadWebSocketClient implements WebSocket.Listener, AutoCloseable {

    private final ConfigManager config;
    private final PreloadCoordinator coordinator;
    private final Logger logger;
    private final HttpClient httpClient;
    private final ExecutorService webSocketExecutor;
    private final ScheduledExecutorService scheduler;
    private final AtomicReference<WebSocket> socket = new AtomicReference<>();
    private final AtomicBoolean connecting = new AtomicBoolean();
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicLong lastPongAt = new AtomicLong();
    private final ByteArrayOutputStream incoming = new ByteArrayOutputStream(512);

    public PreloadWebSocketClient(ConfigManager config,
                                  PreloadCoordinator coordinator,
                                  Logger logger) {
        this.config = config;
        this.coordinator = coordinator;
        this.logger = logger;
        this.webSocketExecutor = Executors.newVirtualThreadPerTaskExecutor();
        this.httpClient = HttpClient.newBuilder()
            .connectTimeout(Duration.ofMillis(config.getPreloadTimeoutMs()))
            .executor(webSocketExecutor)
            .build();
        this.scheduler = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "FastSync-Preload-WebSocket");
            thread.setDaemon(true);
            return thread;
        });
    }

    public void start() {
        connect();
        scheduler.scheduleAtFixedRate(this::ping, 5, 5, TimeUnit.SECONDS);
    }

    public boolean isConnected() {
        WebSocket current = socket.get();
        return current != null && !current.isOutputClosed() && !current.isInputClosed();
    }

    private void connect() {
        if (closed.get() || !connecting.compareAndSet(false, true)) return;
        try {
            httpClient.newWebSocketBuilder()
                .connectTimeout(Duration.ofMillis(config.getPreloadTimeoutMs()))
                .header("Authorization", "Bearer " + config.getPreloadSharedSecret())
                .header("X-FastSync-Server", config.getServerName())
                .header("X-FastSync-Cluster", config.getClusterId())
                .buildAsync(URI.create(config.getPreloadProxyUrl()), this)
                .whenComplete((connected, failure) -> {
                    connecting.set(false);
                    if (failure != null) {
                        logger.log(Level.WARNING, "[Preload] WebSocket connection failed; normal sync remains active", failure);
                        scheduleReconnect();
                    }
                });
        } catch (RuntimeException failure) {
            connecting.set(false);
            logger.log(Level.WARNING, "[Preload] WebSocket connection setup failed", failure);
            scheduleReconnect();
        }
    }

    private void scheduleReconnect() {
        if (!closed.get()) {
            scheduler.schedule(this::connect, config.getPreloadReconnectDelayMs(), TimeUnit.MILLISECONDS);
        }
    }

    @Override
    public void onOpen(WebSocket webSocket) {
        if (closed.get()) {
            webSocket.sendClose(WebSocket.NORMAL_CLOSURE, "backend is shutting down");
            return;
        }
        WebSocket previous = socket.getAndSet(webSocket);
        if (previous != null && previous != webSocket) {
            previous.sendClose(WebSocket.NORMAL_CLOSURE, "replaced");
        }
        logger.info("[Preload] Connected to proxy WebSocket as " + config.getServerName());
        lastPongAt.set(System.currentTimeMillis());
        webSocket.request(1);
    }

    @Override
    public CompletionStage<?> onBinary(WebSocket webSocket, ByteBuffer data, boolean last) {
        try {
            synchronized (incoming) {
                if (incoming.size() + data.remaining() > PreloadProtocol.MAX_FRAME_BYTES) {
                    incoming.reset();
                    throw new IllegalArgumentException("preload WebSocket frame exceeds safety limit");
                }
                byte[] chunk = new byte[data.remaining()];
                data.get(chunk);
                incoming.writeBytes(chunk);
                if (last) {
                    byte[] frame = incoming.toByteArray();
                    incoming.reset();
                    PreloadProtocol.Message command = PreloadProtocol.decode(frame);
                    coordinator.handle(command).whenComplete((response, failure) -> {
                        if (failure != null) {
                            logger.log(Level.WARNING, "[Preload] Failed to handle proxy command", failure);
                        } else {
                            send(response);
                        }
                    });
                }
            }
        } catch (RuntimeException failure) {
            logger.log(Level.WARNING, "[Preload] Rejected malformed WebSocket frame", failure);
            webSocket.sendClose(1002, "invalid preload frame");
        } finally {
            webSocket.request(1);
        }
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletionStage<?> onPing(WebSocket webSocket, ByteBuffer message) {
        webSocket.request(1);
        return webSocket.sendPong(message);
    }

    @Override
    public CompletionStage<?> onPong(WebSocket webSocket, ByteBuffer message) {
        lastPongAt.set(System.currentTimeMillis());
        webSocket.request(1);
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
        disconnected(webSocket, "closed: " + statusCode + " " + reason, null);
        return CompletableFuture.completedFuture(null);
    }

    @Override
    public void onError(WebSocket webSocket, Throwable error) {
        disconnected(webSocket, "transport error", error);
    }

    private void disconnected(WebSocket webSocket, String reason, Throwable failure) {
        if (!socket.compareAndSet(webSocket, null)) return;
        synchronized (incoming) {
            incoming.reset();
        }
        if (failure == null) {
            logger.warning("[Preload] Proxy WebSocket " + reason + "; falling back to normal sync");
        } else {
            logger.log(Level.WARNING, "[Preload] Proxy WebSocket " + reason
                + "; falling back to normal sync", failure);
        }
        if (!closed.get()) {
            coordinator.onTransportDisconnected();
            scheduleReconnect();
        }
    }

    private void send(PreloadProtocol.Message message) {
        WebSocket current = socket.get();
        if (current == null) return;
        current.sendBinary(ByteBuffer.wrap(PreloadProtocol.encode(message)), true)
            .exceptionally(failure -> {
                disconnected(current, "send failed", failure);
                return null;
            });
    }

    private void ping() {
        WebSocket current = socket.get();
        if (current != null) {
            if (System.currentTimeMillis() - lastPongAt.get() > 15_000L) {
                current.abort();
                disconnected(current, "heartbeat timed out", null);
                return;
            }
            current.sendPing(ByteBuffer.wrap(new byte[] { 'F', 'S' }))
                .exceptionally(failure -> {
                    disconnected(current, "ping failed", failure);
                    return null;
                });
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        WebSocket current = socket.getAndSet(null);
        if (current != null) {
            try {
                current.sendClose(WebSocket.NORMAL_CLOSURE, "backend shutdown")
                    .orTimeout(2, TimeUnit.SECONDS).join();
            } catch (RuntimeException ignored) {
                current.abort();
            }
        }
        scheduler.shutdownNow();
        webSocketExecutor.shutdownNow();
    }
}
