package com.fastsync.preload;

import com.fastsync.FastSync;
import com.fastsync.config.ConfigManager;
import com.fastsync.data.PlayerData;
import com.fastsync.sync.SyncManager;
import com.fastsync.util.SchedulerUtil;
import org.bukkit.Bukkit;
import org.bukkit.entity.Player;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Backend state machine for source freeze/save and target preload operations. */
public final class PreloadCoordinator implements AutoCloseable {

    public enum LoginDecision { PRELOADED, FALLBACK }

    private enum State { PREPARING, READY, CANCELLING, CONSUMED, COMMITTED, CLOSED }

    private final FastSync plugin;
    private final ConfigManager config;
    private final SyncManager syncManager;
    private final OfflinePlayerDataWriter offlineWriter;
    private final Logger logger;
    private final ExecutorService ioExecutor;
    private final ScheduledExecutorService timer;
    private final ConcurrentHashMap<UUID, SourceSession> sourceSessions = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<UUID, TargetSession> targetSessions = new ConcurrentHashMap<>();
    private final java.util.Set<UUID> frozenPlayers = ConcurrentHashMap.newKeySet();
    private final java.util.Set<UUID> loginStartedPlayers = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean closed = new AtomicBoolean();

    public PreloadCoordinator(FastSync plugin, ConfigManager config,
                              SyncManager syncManager,
                              OfflinePlayerDataWriter offlineWriter) {
        this.plugin = plugin;
        this.config = config;
        this.syncManager = syncManager;
        this.offlineWriter = offlineWriter;
        this.logger = plugin.getLogger();
        this.ioExecutor = Executors.newVirtualThreadPerTaskExecutor();
        this.timer = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "FastSync-Preload-Timer");
            thread.setDaemon(true);
            return thread;
        });
    }

    public CompletableFuture<PreloadProtocol.Message> handle(PreloadProtocol.Message command) {
        if (closed.get()) {
            return CompletableFuture.completedFuture(failureFor(command, "CLOSED", "preload service is closed"));
        }
        return switch (command.type()) {
            case PreloadProtocol.SOURCE_PREPARE -> prepareSource(command);
            case PreloadProtocol.TARGET_PRELOAD -> preloadTarget(command);
            case PreloadProtocol.SOURCE_COMMITTED -> confirmSourceVersion(command);
            case PreloadProtocol.CANCEL -> cancel(command);
            case PreloadProtocol.COMMIT -> commit(command);
            default -> CompletableFuture.completedFuture(
                failureFor(command, "BAD_TYPE", "backend received a result frame"));
        };
    }

    private CompletableFuture<PreloadProtocol.Message> prepareSource(PreloadProtocol.Message command) {
        if (!config.getServerName().equals(command.sourceServer())) {
            return CompletableFuture.completedFuture(
                PreloadProtocol.result(PreloadProtocol.SOURCE_RESULT, command, false,
                    0, 0, 0, "WRONG_SOURCE", "command was routed to the wrong backend"));
        }
        if (!deadlineAccepted(command)) {
            return CompletableFuture.completedFuture(
                PreloadProtocol.result(PreloadProtocol.SOURCE_RESULT, command, false,
                    0, 0, 0, "BAD_DEADLINE",
                    "handoff deadline is expired or exceeds the backend safety window"));
        }

        SourceSession session = new SourceSession(command);
        SourceSession existing = sourceSessions.putIfAbsent(command.playerId(), session);
        if (existing != null) {
            return CompletableFuture.completedFuture(
                PreloadProtocol.result(PreloadProtocol.SOURCE_RESULT, command, false,
                    0, 0, 0, "BUSY", "another source handoff is active"));
        }
        session.timeout = scheduleDeadline(command, () -> cancelSource(session, "source timeout"));
        CompletableFuture<PreloadProtocol.Message> result = new CompletableFuture<>();
        session.response = result;

        SchedulerUtil.runGlobal(plugin, () -> {
            Player player = Bukkit.getPlayer(command.playerId());
            if (player == null || !player.isOnline()) {
                closeSource(session);
                completeRollback(session.rollback, true);
                result.complete(PreloadProtocol.result(PreloadProtocol.SOURCE_RESULT, command, false,
                    0, 0, 0, "OFFLINE", "source player is no longer online"));
                return;
            }
            SchedulerUtil.runAtEntity(plugin, player, () -> {
                synchronized (session) {
                    if (session.state != State.PREPARING || session.cancelRequested) {
                        closeSource(session);
                        completeRollback(session.rollback, true);
                        result.complete(PreloadProtocol.result(PreloadProtocol.SOURCE_RESULT, command, false,
                            0, 0, 0, "CANCELLED", "handoff was cancelled before capture"));
                        return;
                    }
                    frozenPlayers.add(command.playerId());
                }

                syncManager.saveSourceForHandoff(player).whenComplete((saved, failure) -> {
                    if (failure != null || saved == null || !saved.success()) {
                        frozenPlayers.remove(command.playerId());
                        closeSource(session);
                        completeRollback(session.rollback, true);
                        String detail = failure != null ? failure.getMessage()
                            : saved == null ? "source save returned no result" : saved.detail();
                        result.complete(PreloadProtocol.result(PreloadProtocol.SOURCE_RESULT, command, false,
                            0, 0, 0, "SAVE_FAILED", detail));
                        return;
                    }
                    synchronized (session) {
                        session.version = saved.committedVersion();
                        session.state = State.READY;
                    }
                    if (session.cancelRequested) {
                        startSourceRollback(session, "cancelled while source save was running")
                            .whenComplete((rolledBack, rollbackFailure) ->
                                result.complete(PreloadProtocol.result(
                                    PreloadProtocol.SOURCE_RESULT, command, false,
                                    saved.committedVersion(), 0, 0,
                                    rollbackFailure == null && Boolean.TRUE.equals(rolledBack)
                                        ? "CANCELLED" : "ROLLBACK_FAILED",
                                    rollbackFailure == null && Boolean.TRUE.equals(rolledBack)
                                        ? "source rolled back" : "source remained frozen")));
                    } else {
                        result.complete(PreloadProtocol.result(PreloadProtocol.SOURCE_RESULT, command, true,
                            saved.committedVersion(), 0, 0, "READY", "source snapshot committed"));
                    }
                });
            }, () -> {
                closeSource(session);
                completeRollback(session.rollback, true);
                result.complete(PreloadProtocol.result(PreloadProtocol.SOURCE_RESULT, command, false,
                    0, 0, 0, "OFFLINE", "source entity retired before capture"));
            });
        });
        return result;
    }

    private CompletableFuture<PreloadProtocol.Message> preloadTarget(PreloadProtocol.Message command) {
        if (!config.getServerName().equals(command.targetServer())) {
            return CompletableFuture.completedFuture(
                PreloadProtocol.result(PreloadProtocol.TARGET_RESULT, command, false,
                    0, 0, 0, "WRONG_TARGET", "command was routed to the wrong backend"));
        }
        if (!deadlineAccepted(command)) {
            return CompletableFuture.completedFuture(
                PreloadProtocol.result(PreloadProtocol.TARGET_RESULT, command, false,
                    0, 0, 0, "BAD_DEADLINE",
                    "handoff deadline is expired or exceeds the backend safety window"));
        }

        TargetSession session = new TargetSession(command);
        TargetSession existing = targetSessions.putIfAbsent(command.playerId(), session);
        if (existing != null) {
            return CompletableFuture.completedFuture(
                PreloadProtocol.result(PreloadProtocol.TARGET_RESULT, command, false,
                    0, 0, 0, "BUSY", "another target preload is active"));
        }
        session.timeout = scheduleDeadline(command, () -> cancelTarget(session, "target timeout"));

        CompletableFuture<PreloadProtocol.Message> result = new CompletableFuture<>();
        session.response = result;
        CompletableFuture.supplyAsync(() -> {
            UUID uuid = command.playerId();
            try {
                if (loginStartedPlayers.contains(uuid) || session.cancelRequested) {
                    return PreloadProtocol.result(PreloadProtocol.TARGET_RESULT, command, false,
                        0, 0, 0, "EARLY_LOGIN", "player login started before preload" );
                }

                SyncManager.LoadResult loaded = syncManager.loadPlayerDataForPreload(
                    uuid,
                    () -> loginStartedPlayers.contains(uuid) || session.cancelRequested,
                    command.deadlineEpochMs(),
                    (token, lockSession) -> {
                        session.fencingToken = token;
                        session.lockSessionId = lockSession;
                    });
                if (!loaded.isSuccess()) {
                    return PreloadProtocol.result(PreloadProtocol.TARGET_RESULT, command, false,
                        0, 0, 0, "LOAD_FAILED", loaded.getMessage());
                }
                if (!syncManager.hasPendingPreload(uuid)) {
                    discardTargetPreload(session, "preload event bypassed target load");
                    return PreloadProtocol.result(PreloadProtocol.TARGET_RESULT, command, false,
                        0, 0, 0, "LOAD_BYPASSED", "target preload was bypassed by an API listener");
                }
                long loadedVersion = syncManager.getPendingVersion(uuid);
                long sourceVersion;
                try {
                    long remaining = command.deadlineEpochMs() - System.currentTimeMillis();
                    if (remaining <= 0) throw new java.util.concurrent.TimeoutException();
                    sourceVersion = session.sourceVersion.get(remaining, TimeUnit.MILLISECONDS);
                } catch (java.util.concurrent.TimeoutException timeout) {
                    discardTargetPreload(session, "source version confirmation timed out");
                    return PreloadProtocol.result(PreloadProtocol.TARGET_RESULT, command, false,
                        0, 0, 0, "SOURCE_TIMEOUT", "source commit was not confirmed before deadline");
                }
                if (sourceVersion != loadedVersion) {
                    discardTargetPreload(session, "source/target version mismatch");
                    return PreloadProtocol.result(PreloadProtocol.TARGET_RESULT, command, false,
                        loadedVersion, 0, 0, "VERSION_MISMATCH",
                        "target loaded version " + loadedVersion
                            + " but source committed " + sourceVersion);
                }
                session.installLock.lock();
                try {
                    if (loginStartedPlayers.contains(uuid) || session.cancelRequested) {
                        discardTargetPreload(session, "early login/cancel during target load");
                        return PreloadProtocol.result(PreloadProtocol.TARGET_RESULT, command, false,
                            0, 0, 0, "EARLY_LOGIN", "target preload cancelled before file install");
                    }

                    long vanillaMask = 0L;
                    PlayerData data = syncManager.getPendingPreloadData(uuid);
                    if (data != null && config.isPreloadOfflinePlayerDataEnabled()) {
                        OfflinePlayerDataWriter.WriteResult written = offlineWriter.write(
                            uuid, command.transferId(), data, config,
                            () -> loginStartedPlayers.contains(uuid) || session.cancelRequested);
                        if (!written.success()) {
                            discardTargetPreload(session, "offline playerdata write failed");
                            return PreloadProtocol.result(PreloadProtocol.TARGET_RESULT, command, false,
                                0, 0, 0,
                                written.status() == OfflinePlayerDataWriter.WriteResult.Status.CANCELLED
                                    ? "EARLY_LOGIN" : "OFFLINE_WRITE_FAILED",
                                written.detail());
                        }
                        vanillaMask = written.vanillaFieldMask();
                    }

                    synchronized (session) {
                        if (session.cancelRequested || loginStartedPlayers.contains(uuid)) {
                            discardTargetPreload(session, "cancelled immediately before READY");
                            return PreloadProtocol.result(PreloadProtocol.TARGET_RESULT, command, false,
                                0, 0, 0, "CANCELLED", "target preload cancelled");
                        }
                        session.version = syncManager.getPendingVersion(uuid);
                        long pendingToken = syncManager.getPendingFencingToken(uuid);
                        if (session.fencingToken <= 0
                                || pendingToken != session.fencingToken) {
                            discardTargetPreload(session, "target preload has no fencing token");
                            return PreloadProtocol.result(PreloadProtocol.TARGET_RESULT, command, false,
                                0, 0, 0, "INVALID_LOCK", "target preload has no fencing token");
                        }
                        if (!syncManager.markPendingPreloadLock(
                                uuid, session.version, session.fencingToken)) {
                            discardTargetPreload(
                                session, "target preload lock metadata was inconsistent");
                            return PreloadProtocol.result(PreloadProtocol.TARGET_RESULT, command, false,
                                0, 0, 0, "INVALID_LOCK",
                                "target preload lock metadata was inconsistent");
                        }
                        session.vanillaMask = vanillaMask;
                        session.state = State.READY;
                    }
                    return PreloadProtocol.result(PreloadProtocol.TARGET_RESULT, command, true,
                        session.version, session.fencingToken, vanillaMask,
                        "READY", "target data preloaded");
                } finally {
                    session.installLock.unlock();
                }
            } catch (Throwable failure) {
                discardTargetPreload(session, "target preload exception");
                logger.log(Level.WARNING, "[Preload] Target preload failed for " + uuid, failure);
                return PreloadProtocol.result(PreloadProtocol.TARGET_RESULT, command, false,
                    0, 0, 0, "LOAD_FAILED",
                    failure.getMessage() == null ? failure.getClass().getSimpleName() : failure.getMessage());
            }
        }, ioExecutor).whenComplete((message, failure) -> {
            if (failure != null) {
                result.completeExceptionally(failure);
            } else {
                result.complete(message);
            }
        });
        result.whenComplete((message, failure) -> {
            if (failure != null || (message != null && !message.success())) {
                cancelTarget(session, "target preload did not reach READY");
            }
        });
        return result;
    }

    private CompletableFuture<PreloadProtocol.Message> confirmSourceVersion(
            PreloadProtocol.Message command) {
        if (!config.getServerName().equals(command.targetServer())) {
            return CompletableFuture.completedFuture(PreloadProtocol.result(
                PreloadProtocol.SOURCE_COMMITTED_RESULT, command, false,
                0, 0, 0, "WRONG_TARGET", "source confirmation reached the wrong backend"));
        }
        if (!deadlineAccepted(command) || !command.success() || command.dataVersion() < 0) {
            return CompletableFuture.completedFuture(PreloadProtocol.result(
                PreloadProtocol.SOURCE_COMMITTED_RESULT, command, false,
                0, 0, 0, "BAD_CONFIRMATION", "source confirmation is invalid or expired"));
        }
        TargetSession session = targetSessions.get(command.playerId());
        if (session == null || !session.command.transferId().equals(command.transferId())) {
            return CompletableFuture.completedFuture(PreloadProtocol.result(
                PreloadProtocol.SOURCE_COMMITTED_RESULT, command, false,
                0, 0, 0, "NO_TARGET_SESSION", "target preload session does not exist"));
        }
        synchronized (session) {
            if (session.cancelRequested || session.state == State.CLOSED) {
                return CompletableFuture.completedFuture(PreloadProtocol.result(
                    PreloadProtocol.SOURCE_COMMITTED_RESULT, command, false,
                    0, 0, 0, "CANCELLED", "target preload session is cancelling"));
            }
            if (!session.sourceVersion.complete(command.dataVersion())) {
                try {
                    long confirmed = session.sourceVersion.getNow(Long.MIN_VALUE);
                    if (confirmed != command.dataVersion()) {
                        return CompletableFuture.completedFuture(PreloadProtocol.result(
                            PreloadProtocol.SOURCE_COMMITTED_RESULT, command, false,
                            confirmed, 0, 0, "VERSION_CONFLICT",
                            "target already confirmed source version " + confirmed));
                    }
                } catch (java.util.concurrent.CompletionException cancelled) {
                    return CompletableFuture.completedFuture(PreloadProtocol.result(
                        PreloadProtocol.SOURCE_COMMITTED_RESULT, command, false,
                        0, 0, 0, "CANCELLED", "source version gate is closed"));
                }
            }
        }
        return CompletableFuture.completedFuture(PreloadProtocol.result(
            PreloadProtocol.SOURCE_COMMITTED_RESULT, command, true,
            command.dataVersion(), 0, 0, "CONFIRMED", "source version gate opened"));
    }

    private CompletableFuture<PreloadProtocol.Message> cancel(PreloadProtocol.Message command) {
        CompletableFuture<Boolean> source = CompletableFuture.completedFuture(true);
        CompletableFuture<Boolean> target = CompletableFuture.completedFuture(true);
        if (config.getServerName().equals(command.sourceServer())) {
            SourceSession session = sourceSessions.get(command.playerId());
            source = session == null || !session.command.transferId().equals(command.transferId())
                ? source : cancelSource(session, command.detail());
        }
        if (config.getServerName().equals(command.targetServer())) {
            TargetSession session = targetSessions.get(command.playerId());
            target = session == null || !session.command.transferId().equals(command.transferId())
                ? target : cancelTarget(session, command.detail());
        }
        return source.thenCombine(target, (sourceOk, targetOk) ->
            PreloadProtocol.result(PreloadProtocol.CANCEL_RESULT, command,
                sourceOk && targetOk, 0, 0, 0,
                sourceOk && targetOk ? "CANCELLED" : "ROLLBACK_FAILED",
                sourceOk && targetOk ? "preload state rolled back" : "rollback could not safely complete"));
    }

    private CompletableFuture<PreloadProtocol.Message> commit(PreloadProtocol.Message command) {
        if (config.getServerName().equals(command.sourceServer())) {
            SourceSession source = sourceSessions.get(command.playerId());
            if (source != null && source.command.transferId().equals(command.transferId())) {
                synchronized (source) {
                    if (source.state == State.READY) {
                        source.state = State.COMMITTED;
                        cancelTimeout(source.timeout);
                    }
                }
            }
        }
        TargetSession target = targetSessions.get(command.playerId());
        if (target != null && target.command.transferId().equals(command.transferId())) {
            synchronized (target) {
                if (target.state == State.CONSUMED) {
                    target.state = State.COMMITTED;
                    cancelTimeout(target.timeout);
                }
            }
        }
        return CompletableFuture.completedFuture(
            PreloadProtocol.result(PreloadProtocol.CANCEL_RESULT, command, true,
                0, 0, 0, "COMMITTED", "arrival committed"));
    }

    private CompletableFuture<Boolean> cancelSource(SourceSession session, String reason) {
        synchronized (session) {
            session.cancelRequested = true;
            if (session.state == State.CLOSED || session.state == State.COMMITTED) {
                return CompletableFuture.completedFuture(true);
            }
            if (session.rollback != null) return session.rollback;
            session.rollback = new CompletableFuture<>();
            if (session.state == State.PREPARING) {
                // Capture/save may already be running. It owns the per-player
                // save lane and must reach a terminal result before rollback
                // can safely decide whether a lock needs to be reacquired.
                return session.rollback;
            }
        }
        return startSourceRollback(session, reason);
    }

    private CompletableFuture<Boolean> startSourceRollback(SourceSession session, String reason) {
        synchronized (session) {
            if (session.state == State.CLOSED || session.state == State.COMMITTED) {
                completeRollback(session.rollback, true);
                return session.rollback != null ? session.rollback
                    : CompletableFuture.completedFuture(true);
            }
            session.state = State.CANCELLING;
            if (session.rollback == null) session.rollback = new CompletableFuture<>();
            if (session.rollbackStarted) return session.rollback;
            session.rollbackStarted = true;
        }
        cancelTimeout(session.timeout);

        CompletableFuture<Boolean> rollback = session.rollback;
        queryPlayer(session.command.playerId()).whenComplete((player, lookupFailure) -> {
            if (lookupFailure != null || player == null || !player.isOnline()) {
                syncManager.completeSourceHandoff(session.command.playerId());
                frozenPlayers.remove(session.command.playerId());
                closeSource(session);
                rollback.complete(true);
                return;
            }
            try {
                ioExecutor.execute(() -> {
                    long rollbackDeadline = System.currentTimeMillis() + config.getPreloadTimeoutMs();
                    SyncManager.HandoffResumeResult resumed = syncManager.resumeSourceAfterHandoff(
                        session.command.playerId(), session.version, rollbackDeadline);
                    if (!resumed.success()) {
                        logger.severe("[Preload] Refusing to unfreeze " + session.command.playerId()
                            + " after " + reason + ": " + resumed.detail());
                        rollback.complete(false);
                        return;
                    }
                    SchedulerUtil.runAtEntity(plugin, player, () -> {
                        frozenPlayers.remove(session.command.playerId());
                        closeSource(session);
                        rollback.complete(true);
                    }, () -> ioExecutor.execute(() -> {
                        boolean released = syncManager.releaseResumedSourceAfterDeparture(
                            session.command.playerId(), resumed.fencingToken(),
                            System.currentTimeMillis() + config.getPreloadTimeoutMs());
                        frozenPlayers.remove(session.command.playerId());
                        closeSource(session);
                        rollback.complete(released);
                    }));
                });
            } catch (java.util.concurrent.RejectedExecutionException rejected) {
                logger.log(Level.WARNING, "[Preload] Source rollback executor is closed", rejected);
                rollback.complete(false);
            }
        });
        return rollback;
    }

    private CompletableFuture<Boolean> cancelTarget(TargetSession session, String reason) {
        CompletableFuture<PreloadProtocol.Message> inFlight = null;
        synchronized (session) {
            session.cancelRequested = true;
            session.sourceVersion.completeExceptionally(
                new java.util.concurrent.CancellationException(reason));
            if (session.state == State.CLOSED || session.state == State.COMMITTED) {
                return CompletableFuture.completedFuture(true);
            }
            if (session.state == State.CONSUMED) {
                return CompletableFuture.completedFuture(false);
            }
            if (session.rollback != null) return session.rollback;
            session.rollback = new CompletableFuture<>();
            if (session.state == State.PREPARING) {
                inFlight = session.response;
            }
            session.state = State.CANCELLING;
        }
        cancelTimeout(session.timeout);
        CompletableFuture<Boolean> rollback = session.rollback;
        Runnable release = () -> {
            boolean released = releaseTargetUntilDeadline(session, reason);
            closeTarget(session);
            rollback.complete(released);
        };
        if (inFlight != null && !inFlight.isDone()) {
            inFlight.whenComplete((ignored, failure) -> ioExecutor.execute(release));
        } else {
            ioExecutor.execute(release);
        }
        return rollback;
    }

    private boolean releaseTargetUntilDeadline(TargetSession session, String reason) {
        long deadline = System.currentTimeMillis() + config.getPreloadTimeoutMs();
        do {
            if (discardTargetPreload(session, reason)) {
                return true;
            }
            try {
                Thread.sleep(100L);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return false;
            }
        } while (System.currentTimeMillis() < deadline);
        logger.severe("[Preload] Target lock cleanup did not complete for "
            + session.command.playerId() + " before the rollback deadline");
        return false;
    }

    private boolean discardTargetPreload(TargetSession session, String reason) {
        return syncManager.discardPendingPreload(
            session.command.playerId(), session.fencingToken,
            session.lockSessionId, reason);
    }

    /** Called from AsyncPlayerPreLoginEvent before the normal database load. */
    public LoginDecision beforeLogin(UUID uuid) {
        loginStartedPlayers.add(uuid);
        TargetSession session = targetSessions.get(uuid);
        if (session == null) return LoginDecision.FALLBACK;

        session.installLock.lock();
        try {
            synchronized (session) {
                if (session.state == State.READY
                        && session.command.deadlineEpochMs() > System.currentTimeMillis()
                        && syncManager.isPendingPreloadLockValid(
                            uuid, session.version, session.fencingToken)) {
                    session.state = State.CONSUMED;
                    cancelTimeout(session.timeout);
                    syncManager.markPreAppliedVanillaFields(uuid, session.vanillaMask);
                    return LoginDecision.PRELOADED;
                }
                if (session.state == State.PREPARING) {
                    session.cancelRequested = true;
                }
            }
        } finally {
            session.installLock.unlock();
        }
        try {
            cancelTarget(session, "player login started before READY")
                .get(config.getPreloadTimeoutMs(), TimeUnit.MILLISECONDS);
        } catch (Exception ignored) {
            // The normal load below remains fenced and will fail closed if the
            // preload lock could not be released in time.
        }
        return LoginDecision.FALLBACK;
    }

    public void afterPreLogin(UUID uuid, boolean admitted) {
        if (!admitted) loginStartedPlayers.remove(uuid);
    }

    /** Release a consumed preload when a later pre-login listener denies entry. */
    public void abortLogin(UUID uuid) {
        loginStartedPlayers.remove(uuid);
        TargetSession session = targetSessions.get(uuid);
        if (session != null) {
            synchronized (session) {
                session.cancelRequested = true;
                session.state = State.CANCELLING;
                session.sourceVersion.completeExceptionally(
                    new java.util.concurrent.CancellationException("backend shutdown"));
            }
            cancelTimeout(session.timeout);
            try {
                ioExecutor.execute(() -> {
                    releaseTargetUntilDeadline(session,
                        "pre-login was denied after FastSync load");
                    closeTarget(session);
                });
            } catch (java.util.concurrent.RejectedExecutionException rejected) {
                discardTargetPreload(session, "pre-login denied during backend shutdown");
                closeTarget(session);
            }
            return;
        }
        syncManager.discardPendingPreload(uuid, "pre-login was denied after FastSync load");
    }

    public void onJoin(UUID uuid) {
        loginStartedPlayers.remove(uuid);
        TargetSession target = targetSessions.get(uuid);
        if (target != null) {
            synchronized (target) {
                if (target.state == State.CONSUMED || target.state == State.COMMITTED) {
                    closeTarget(target);
                }
            }
        }
    }

    /** @return true when the normal quit save must be skipped. */
    public boolean onQuit(UUID uuid) {
        loginStartedPlayers.remove(uuid);
        TargetSession target = targetSessions.get(uuid);
        if (target != null) {
            synchronized (target) {
                if (target.state == State.CONSUMED || target.state == State.COMMITTED) {
                    closeTarget(target);
                } else {
                    cancelTarget(target, "player quit before target preload was consumed");
                }
            }
        }
        SourceSession source = sourceSessions.get(uuid);
        if (source != null && syncManager.isSourceHandoffReleased(uuid)) {
            syncManager.completeSourceHandoff(uuid);
            frozenPlayers.remove(uuid);
            closeSource(source);
            return true;
        }
        return false;
    }

    public boolean isFrozen(UUID uuid) {
        return frozenPlayers.contains(uuid);
    }

    public void onTransportDisconnected() {
        sourceSessions.values().forEach(session -> cancelSource(session, "WebSocket disconnected"));
        targetSessions.values().forEach(session -> cancelTarget(session, "WebSocket disconnected"));
    }

    private CompletableFuture<Player> queryPlayer(UUID uuid) {
        CompletableFuture<Player> future = new CompletableFuture<>();
        SchedulerUtil.runGlobal(plugin, () -> future.complete(Bukkit.getPlayer(uuid)));
        return future;
    }

    private ScheduledFuture<?> scheduleDeadline(PreloadProtocol.Message command, Runnable timeoutAction) {
        long delay = Math.max(1L, command.deadlineEpochMs() - System.currentTimeMillis());
        return timer.schedule(timeoutAction, delay, TimeUnit.MILLISECONDS);
    }

    private boolean deadlineAccepted(PreloadProtocol.Message command) {
        long remaining = command.deadlineEpochMs() - System.currentTimeMillis();
        return remaining > 0 && remaining <= config.getPreloadTimeoutMs() + 1_000L;
    }

    private static void cancelTimeout(ScheduledFuture<?> timeout) {
        if (timeout != null) timeout.cancel(false);
    }

    private static void completeRollback(CompletableFuture<Boolean> rollback, boolean value) {
        if (rollback != null) rollback.complete(value);
    }

    private void closeSource(SourceSession session) {
        synchronized (session) {
            session.state = State.CLOSED;
        }
        cancelTimeout(session.timeout);
        sourceSessions.remove(session.command.playerId(), session);
    }

    private void closeTarget(TargetSession session) {
        synchronized (session) {
            session.state = State.CLOSED;
        }
        cancelTimeout(session.timeout);
        targetSessions.remove(session.command.playerId(), session);
    }

    private static PreloadProtocol.Message failureFor(PreloadProtocol.Message command,
                                                       String code, String detail) {
        int type = command.type() == PreloadProtocol.SOURCE_PREPARE
            ? PreloadProtocol.SOURCE_RESULT
            : command.type() == PreloadProtocol.TARGET_PRELOAD
                ? PreloadProtocol.TARGET_RESULT
                : command.type() == PreloadProtocol.SOURCE_COMMITTED
                    ? PreloadProtocol.SOURCE_COMMITTED_RESULT : PreloadProtocol.CANCEL_RESULT;
        return PreloadProtocol.result(type, command, false, 0, 0, 0, code, detail);
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;

        // Stop target work first, wait once for cooperative cancellation, then
        // synchronously release any READY lock before SyncManager shuts down.
        java.util.List<CompletableFuture<?>> targetWork = new java.util.ArrayList<>();
        targetSessions.values().forEach(session -> {
            synchronized (session) {
                session.cancelRequested = true;
                session.state = State.CANCELLING;
            }
            cancelTimeout(session.timeout);
            if (session.response != null) targetWork.add(session.response);
        });
        if (!targetWork.isEmpty()) {
            try {
                CompletableFuture.allOf(targetWork.toArray(CompletableFuture[]::new))
                    .get(config.getPreloadTimeoutMs(), TimeUnit.MILLISECONDS);
            } catch (Exception ignored) {
                // discardPendingPreload below is still fenced and fail-closed.
            }
        }
        targetSessions.values().forEach(session -> {
            discardTargetPreload(session, "backend shutdown");
            closeTarget(session);
        });

        // A source that already committed its frozen snapshot no longer owns a
        // lock and needs only local cleanup. A capture still in flight is left
        // to the final-save executor; shutdown's pending-save drain waits for it.
        sourceSessions.values().forEach(session -> {
            cancelTimeout(session.timeout);
            synchronized (session) {
                session.cancelRequested = false;
                session.state = State.COMMITTED;
            }
            if (syncManager.isSourceHandoffReleased(session.command.playerId())) {
                syncManager.completeSourceHandoff(session.command.playerId());
            }
            frozenPlayers.remove(session.command.playerId());
        });
        sourceSessions.clear();
        timer.shutdownNow();
        ioExecutor.shutdownNow();
    }

    private static final class SourceSession {
        final PreloadProtocol.Message command;
        volatile State state = State.PREPARING;
        volatile boolean cancelRequested;
        volatile long version;
        volatile ScheduledFuture<?> timeout;
        volatile CompletableFuture<PreloadProtocol.Message> response;
        volatile CompletableFuture<Boolean> rollback;
        volatile boolean rollbackStarted;

        SourceSession(PreloadProtocol.Message command) { this.command = command; }
    }

    private static final class TargetSession {
        final PreloadProtocol.Message command;
        volatile State state = State.PREPARING;
        volatile boolean cancelRequested;
        volatile long version;
        volatile long fencingToken;
        volatile String lockSessionId;
        volatile long vanillaMask;
        volatile ScheduledFuture<?> timeout;
        volatile CompletableFuture<PreloadProtocol.Message> response;
        volatile CompletableFuture<Boolean> rollback;
        final CompletableFuture<Long> sourceVersion = new CompletableFuture<>();
        final java.util.concurrent.locks.ReentrantLock installLock =
            new java.util.concurrent.locks.ReentrantLock();

        TargetSession(PreloadProtocol.Message command) { this.command = command; }
    }
}
