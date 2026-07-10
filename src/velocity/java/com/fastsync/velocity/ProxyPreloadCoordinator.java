package com.fastsync.velocity;

import com.fastsync.preload.PreloadProtocol;
import org.slf4j.Logger;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/** Proxy-side transaction coordinator for the two-backend preload handshake. */
public final class ProxyPreloadCoordinator implements PreloadWebSocketServer.Listener, AutoCloseable {

    private final ProxyConfig config;
    private final Logger logger;
    private final ConcurrentHashMap<ResponseKey, CompletableFuture<PreloadProtocol.Message>> pending =
        new ConcurrentHashMap<>();
    private final ConcurrentHashMap<UUID, Transfer> transfers = new ConcurrentHashMap<>();
    private final ScheduledExecutorService timer = Executors.newSingleThreadScheduledExecutor(runnable -> {
        Thread thread = new Thread(runnable, "FastSync-Proxy-Preload-Timer");
        thread.setDaemon(true);
        return thread;
    });
    private volatile PreloadWebSocketServer transport;

    public ProxyPreloadCoordinator(ProxyConfig config, Logger logger) {
        this.config = config;
        this.logger = logger;
    }

    public void setTransport(PreloadWebSocketServer transport) {
        this.transport = transport;
    }

    public boolean canPreload(String sourceServer, String targetServer) {
        PreloadWebSocketServer current = transport;
        return config.isPreloadEnabled() && current != null && !sourceServer.equals(targetServer)
            && current.isConnected(sourceServer) && current.isConnected(targetServer);
    }

    /**
     * Pause ServerPreConnectEvent until source save and target preload finish.
     * The returned future always completes normally. {@code true} means the
     * connection may proceed (READY or safe fallback); {@code false} means a
     * newer request superseded this event and the stale connection must stop.
     */
    public CompletableFuture<Boolean> prepare(UUID playerId, String sourceServer, String targetServer) {
        PreloadWebSocketServer current = transport;
        if (!config.isPreloadEnabled() || current == null || sourceServer.equals(targetServer)
                || !current.isConnected(sourceServer) || !current.isConnected(targetServer)) {
            return CompletableFuture.completedFuture(true);
        }

        long deadline = System.currentTimeMillis() + config.getPreloadTimeoutMs();
        Transfer transfer = new Transfer(UUID.randomUUID(), playerId, sourceServer, targetServer, deadline);
        Transfer previous = transfers.put(playerId, transfer);
        if (previous != null) {
            previous.superseded = true;
            rollback(previous, "superseded by a new server request");
        }
        transfer.timeout = timer.schedule(() -> {
            if (transfers.remove(playerId, transfer)) {
                rollback(transfer, "backend connection did not complete before preload deadline");
            }
        }, config.getPreloadTimeoutMs(), TimeUnit.MILLISECONDS);

        PreloadProtocol.Message source = PreloadProtocol.command(
            PreloadProtocol.SOURCE_PREPARE, transfer.id, playerId,
            sourceServer, targetServer, deadline, "prepare source");
        PreloadProtocol.Message target = PreloadProtocol.command(
            PreloadProtocol.TARGET_PRELOAD, transfer.id, playerId,
            sourceServer, targetServer, deadline, "preload target");

        // Register and dispatch both commands before attaching completion
        // handlers. The target can begin lock acquisition while the source is
        // freezing and saving; fencing still prevents it from reading until
        // the source has atomically committed and released ownership.
        CompletableFuture<PreloadProtocol.Message> sourceResponse =
            await(sourceServer, source, PreloadProtocol.SOURCE_RESULT);
        CompletableFuture<PreloadProtocol.Message> targetResponse =
            await(targetServer, target, PreloadProtocol.TARGET_RESULT);
        CompletableFuture<PreloadProtocol.Message> sourceConfirmed = sourceResponse
            .thenCompose(sourceResult -> {
                requireReady(sourceResult, "source");
                PreloadProtocol.Message confirmation =
                    PreloadProtocol.sourceCommitted(sourceResult, sourceResult.dataVersion());
                return await(targetServer, confirmation,
                    PreloadProtocol.SOURCE_COMMITTED_RESULT).thenApply(acknowledgement -> {
                        requireReady(acknowledgement, "target source-version gate");
                        return sourceResult;
                    });
            });
        CompletableFuture<Void> pipeline = completeWhenBothReady(
            transfer, sourceConfirmed, targetResponse);

        return pipeline.handle((ignored, failure) -> {
            if (failure != null) {
                rollback(transfer, rootMessage(failure));
                transfers.remove(playerId, transfer);
                if (transfer.superseded) {
                    if (config.isDebug()) {
                        logger.info("[Preload] Discarded superseded transfer {} for {} ({} -> {})",
                            transfer.id, playerId, sourceServer, targetServer);
                    }
                } else {
                    logger.warn("[Preload] Falling back to normal sync for {} ({} -> {}): {}",
                        playerId, sourceServer, targetServer, rootMessage(failure));
                }
            }
            return !transfer.superseded;
        });
    }

    private CompletableFuture<Void> completeWhenBothReady(
            Transfer transfer,
            CompletableFuture<PreloadProtocol.Message> sourceResponse,
            CompletableFuture<PreloadProtocol.Message> targetResponse) {
        CompletableFuture<Void> completed = new CompletableFuture<>();
        AtomicReference<PreloadProtocol.Message> sourceReady = new AtomicReference<>();
        AtomicReference<PreloadProtocol.Message> targetReady = new AtomicReference<>();

        sourceResponse.whenComplete((response, failure) -> {
            if (failure != null) {
                completed.completeExceptionally(failure);
                return;
            }
            try {
                requireReady(response, "source");
                sourceReady.set(response);
                tryCompleteReadyTransfer(transfer, sourceReady.get(), targetReady.get(), completed);
            } catch (Throwable rejected) {
                completed.completeExceptionally(rejected);
            }
        });
        targetResponse.whenComplete((response, failure) -> {
            if (failure != null) {
                completed.completeExceptionally(failure);
                return;
            }
            try {
                requireReady(response, "target");
                targetReady.set(response);
                tryCompleteReadyTransfer(transfer, sourceReady.get(), targetReady.get(), completed);
            } catch (Throwable rejected) {
                completed.completeExceptionally(rejected);
            }
        });
        return completed;
    }

    private void tryCompleteReadyTransfer(
            Transfer transfer,
            PreloadProtocol.Message sourceResult,
            PreloadProtocol.Message targetResult,
            CompletableFuture<Void> completed) {
        if (sourceResult == null || targetResult == null || completed.isDone()) return;
        synchronized (transfer) {
            if (completed.isDone()) return;
            if (transfers.get(transfer.playerId) != transfer || transfer.cancelled.get()) {
                throw new IllegalStateException("preload transaction expired before both backends were READY");
            }
            if (System.currentTimeMillis() >= transfer.deadline) {
                throw new IllegalStateException("preload deadline elapsed before both backends were READY");
            }
            if (targetResult.dataVersion() != sourceResult.dataVersion()) {
                throw new IllegalStateException("target loaded version "
                    + targetResult.dataVersion() + " but source committed " + sourceResult.dataVersion());
            }
            if (targetResult.fencingToken() <= 0) {
                throw new IllegalStateException("target READY response has no fencing token");
            }
            transfer.sourceVersion = sourceResult.dataVersion();
            transfer.targetVersion = targetResult.dataVersion();
            transfer.ready = true;
        }
        if (config.isDebug()) {
            logger.info("[Preload] READY {} {} -> {} (transfer={}, v={})",
                transfer.playerId, transfer.source, transfer.target,
                transfer.id, transfer.targetVersion);
        }
        completed.complete(null);
    }

    public void arrived(UUID playerId, String targetServer) {
        Transfer transfer = transfers.get(playerId);
        if (transfer == null || !transfer.ready || !transfer.target.equals(targetServer)) return;
        if (!transfers.remove(playerId, transfer)) return;
        cancelTimeout(transfer);
        PreloadProtocol.Message commit = PreloadProtocol.command(
            PreloadProtocol.COMMIT, transfer.id, transfer.playerId,
            transfer.source, transfer.target, transfer.deadline, "player arrived");
        sendIfConnected(transfer.source, commit);
        sendIfConnected(transfer.target, commit);
    }

    public void playerDisconnected(UUID playerId) {
        Transfer transfer = transfers.remove(playerId);
        if (transfer != null) rollback(transfer, "player disconnected from proxy");
    }

    public void transferFailed(UUID playerId, String reason) {
        Transfer transfer = transfers.remove(playerId);
        if (transfer != null) rollback(transfer, reason);
    }

    private CompletableFuture<PreloadProtocol.Message> await(
            String backend, PreloadProtocol.Message command, int responseType) {
        long remaining = command.deadlineEpochMs() - System.currentTimeMillis();
        if (remaining <= 0) {
            return CompletableFuture.failedFuture(new IllegalStateException("preload deadline elapsed"));
        }
        ResponseKey key = new ResponseKey(command.transferId(), responseType, backend);
        CompletableFuture<PreloadProtocol.Message> response = new CompletableFuture<>();
        if (pending.putIfAbsent(key, response) != null) {
            return CompletableFuture.failedFuture(new IllegalStateException("duplicate preload response key"));
        }
        PreloadWebSocketServer current = transport;
        if (current == null) {
            pending.remove(key, response);
            return CompletableFuture.failedFuture(new IllegalStateException("preload transport is closed"));
        }
        current.send(backend, command).whenComplete((ignored, sendFailure) -> {
            if (sendFailure != null) response.completeExceptionally(sendFailure);
        });
        response.orTimeout(remaining, TimeUnit.MILLISECONDS)
            .whenComplete((ignored, failure) -> pending.remove(key, response));
        return response.thenApply(message -> {
            if (!message.transferId().equals(command.transferId())
                    || !message.playerId().equals(command.playerId())
                    || !message.sourceServer().equals(command.sourceServer())
                    || !message.targetServer().equals(command.targetServer())) {
                throw new IllegalStateException("backend response identity does not match preload command");
            }
            return message;
        });
    }

    private static void requireReady(PreloadProtocol.Message response, String stage) {
        if (!response.success()) {
            throw new IllegalStateException(stage + " rejected preload: "
                + response.code() + " " + response.detail());
        }
    }

    private void rollback(Transfer transfer, String reason) {
        if (!transfer.cancelled.compareAndSet(false, true)) return;
        cancelTimeout(transfer);
        pending.forEach((key, response) -> {
            if (key.transferId.equals(transfer.id)) {
                response.completeExceptionally(
                    new IllegalStateException("preload transaction cancelled: " + reason));
            }
        });
        PreloadProtocol.Message cancel = PreloadProtocol.command(
            PreloadProtocol.CANCEL, transfer.id, transfer.playerId,
            transfer.source, transfer.target,
            System.currentTimeMillis() + config.getPreloadTimeoutMs(), reason);
        sendIfConnected(transfer.source, cancel);
        if (!transfer.source.equals(transfer.target)) sendIfConnected(transfer.target, cancel);
    }

    private void sendIfConnected(String backend, PreloadProtocol.Message message) {
        PreloadWebSocketServer current = transport;
        if (current != null && current.isConnected(backend)) {
            current.send(backend, message).exceptionally(failure -> {
                if (config.isDebug()) {
                    logger.warn("[Preload] Could not send {} to {}", message.type(), backend, failure);
                }
                return null;
            });
        }
    }

    @Override
    public void onMessage(String serverName, PreloadProtocol.Message message) {
        ResponseKey key = new ResponseKey(message.transferId(), message.type(), serverName);
        CompletableFuture<PreloadProtocol.Message> response = pending.get(key);
        if (response == null) {
            if (config.isDebug()) {
                logger.warn("[Preload] Ignoring unsolicited result type={} transfer={} from {}",
                    message.type(), message.transferId(), serverName);
            }
            return;
        }
        response.complete(message);
    }

    @Override
    public void onDisconnected(String serverName) {
        pending.forEach((key, response) -> {
            if (key.backend.equals(serverName)) {
                response.completeExceptionally(
                    new IllegalStateException("backend WebSocket disconnected: " + serverName));
            }
        });
        transfers.forEach((playerId, transfer) -> {
            if ((transfer.source.equals(serverName) || transfer.target.equals(serverName))
                    && transfers.remove(playerId, transfer)) {
                rollback(transfer, "backend WebSocket disconnected");
            }
        });
    }

    @Override
    public void close() {
        transfers.values().forEach(transfer -> rollback(transfer, "proxy preload shutdown"));
        transfers.clear();
        pending.values().forEach(future ->
            future.completeExceptionally(new IllegalStateException("proxy preload shutdown")));
        pending.clear();
        timer.shutdownNow();
        transport = null;
    }

    private static void cancelTimeout(Transfer transfer) {
        ScheduledFuture<?> timeout = transfer.timeout;
        if (timeout != null) timeout.cancel(false);
    }

    private static String rootMessage(Throwable failure) {
        Throwable root = failure;
        while (root.getCause() != null) root = root.getCause();
        return root.getMessage() == null ? root.getClass().getSimpleName() : root.getMessage();
    }

    private record ResponseKey(UUID transferId, int responseType, String backend) {}

    private static final class Transfer {
        final UUID id;
        final UUID playerId;
        final String source;
        final String target;
        final long deadline;
        final java.util.concurrent.atomic.AtomicBoolean cancelled = new java.util.concurrent.atomic.AtomicBoolean();
        volatile long sourceVersion;
        volatile long targetVersion;
        volatile boolean ready;
        volatile boolean superseded;
        volatile ScheduledFuture<?> timeout;

        Transfer(UUID id, UUID playerId, String source, String target, long deadline) {
            this.id = id;
            this.playerId = playerId;
            this.source = source;
            this.target = target;
            this.deadline = deadline;
        }
    }
}
