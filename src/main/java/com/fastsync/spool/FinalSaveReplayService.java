package com.fastsync.spool;

import com.fastsync.database.DatabaseManager;
import com.fastsync.serialization.CompressionUtil;
import com.fastsync.util.SchedulerUtil;
import org.bukkit.plugin.Plugin;

import java.io.IOException;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Periodic replay service for durable final-save WAL records. */
public class FinalSaveReplayService {

    private static final int MAX_REPLAY_ATTEMPTS = 3;

    private final Logger logger;
    private final FinalSaveSpool spool;
    private final DatabaseManager databaseManager;
    private final Plugin plugin;
    private final int batchSize;
    private final long intervalTicks;
    private final String serverName;
    private final Consumer<UUID> lockReleasedCallback;
    private Object task;
    private volatile boolean running;
    private final AtomicBoolean replaying = new AtomicBoolean(false);

    public record StartupReplayResult(
            long initialPending,
            long remainingPending,
            long failedRecords,
            int batches) {
        public boolean isClean() {
            return remainingPending == 0 && failedRecords == 0;
        }
    }

    public FinalSaveReplayService(Logger logger, FinalSaveSpool spool,
                                   DatabaseManager databaseManager, Plugin plugin,
                                   int batchSize, long intervalTicks, String serverName,
                                   Consumer<UUID> lockReleasedCallback) {
        this.logger = logger;
        this.spool = spool;
        this.databaseManager = databaseManager;
        this.plugin = plugin;
        this.batchSize = batchSize;
        this.intervalTicks = intervalTicks;
        this.serverName = serverName;
        this.lockReleasedCallback = lockReleasedCallback;
    }

    public void start() {
        if (running) return;
        running = true;
        SchedulerUtil.runAsync(plugin, this::replayBatch);
        task = SchedulerUtil.runAsyncTimer(
            plugin, this::replayBatch, intervalTicks, intervalTicks);
        logger.info("[FinalSaveReplay] Started: batch=" + batchSize
            + " interval=" + intervalTicks + " ticks server=" + serverName);
    }

    /**
     * Drain recoverable WAL records before login listeners are registered.
     * The loop stops when a batch makes no progress, indicating that database
     * recovery or operator intervention is required.
     */
    public StartupReplayResult replayPendingOnStartup() {
        long initialPending = spool.getPendingCount();
        int batches = 0;
        while (spool.getPendingCount() > 0) {
            long before = spool.getPendingCount();
            int rewritten = replayBatchExclusive();
            batches++;
            if (spool.getPendingCount() >= before && rewritten == 0) {
                break;
            }
        }
        return new StartupReplayResult(
            initialPending,
            spool.getPendingCount(),
            spool.getFailedCount(),
            batches);
    }

    public void stop() {
        running = false;
        if (task != null) {
            SchedulerUtil.cancel(task);
            task = null;
        }
        long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(5);
        while (replaying.get() && System.nanoTime() < deadline) {
            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            }
        }
        if (replaying.get()) {
            logger.warning("[FinalSaveReplay] Replay is still running after shutdown wait; "
                + "resource shutdown may overlap its current database operation.");
        }
    }

    private void replayBatch() {
        if (!running || !replaying.compareAndSet(false, true)) return;
        try {
            replayBatchExclusive();
        } finally {
            replaying.set(false);
        }
    }

    private int replayBatchExclusive() {
        spool.cleanupExpiredFailed();
        spool.cleanupExpiredDone();
        List<Path> files = spool.listPending(batchSize);
        if (files.isEmpty()) return 0;

        logger.info("[FinalSaveReplay] Replaying " + files.size() + " spooled saves...");
        int succeeded = 0;
        int failed = 0;
        int retained = 0;
        int rewritten = 0;
        Set<UUID> blockedPlayers = new HashSet<>();
        boolean stopAfterUnknownCorruption = false;

        for (Path file : files) {
            if (stopAfterUnknownCorruption) {
                retained++;
                continue;
            }

            FinalSaveSpoolRecord record = null;
            try {
                record = spool.read(file);
                if (blockedPlayers.contains(record.uuid())) {
                    retained++;
                    continue;
                }

                if (!databaseManager.getClusterId().equals(record.clusterId())) {
                    spool.moveToFailed(file, "CLUSTER_MISMATCH: record=" + record.clusterId()
                        + " current=" + databaseManager.getClusterId());
                    failed++;
                    continue;
                }

                // Never put an unverified disk payload into the authoritative DB.
                verifyPayload(record);

                boolean saved;
                try {
                    saved = databaseManager.saveDataAndReleaseLockClearComponents(
                        record.uuid(),
                        record.compressedBlob(),
                        record.checksum(),
                        record.expectedVersion(),
                        record.fencingToken(),
                        record.serverName(),
                        record.lockSessionId());
                } catch (java.sql.SQLException e) {
                    logger.log(Level.FINE, "[FinalSaveReplay] DB error replaying "
                        + record.uuid() + "; will retry next cycle", e);
                    blockedPlayers.add(record.uuid());
                    retained++;
                    continue;
                }

                if (saved) {
                    spool.moveToDone(file);
                    succeeded++;
                    notifyReleased(record.uuid());
                    logger.info("[FinalSaveReplay] Replayed final save for " + record.uuid()
                        + " v" + record.expectedVersion() + " -> v"
                        + (record.expectedVersion() + 1));
                    continue;
                }

                DatabaseManager.FinalSaveState state;
                try {
                    state = databaseManager.getFinalSaveState(record.uuid());
                } catch (java.sql.SQLException e) {
                    logger.log(Level.FINE, "[FinalSaveReplay] DB error reading lock state for "
                        + record.uuid() + "; will retry next cycle", e);
                    blockedPlayers.add(record.uuid());
                    retained++;
                    continue;
                }

                if (state.containsAppliedPayload(
                        record.expectedVersion(), record.checksum(), record.compressedBlob())) {
                    spool.moveToDone(file);
                    succeeded++;
                    notifyReleased(record.uuid());
                    logger.info("[FinalSaveReplay] WAL record was already committed for "
                        + record.uuid() + " at v" + state.version()
                        + "; archived idempotently.");
                    continue;
                }

                if (state.rowExists()
                    && state.isHeldBy(record.serverName(), record.fencingToken(), record.lockSessionId())
                    && state.version() > record.expectedVersion()) {
                    int attemptNumber = record.attempts() + 1;
                    if (attemptNumber < MAX_REPLAY_ATTEMPTS) {
                        try {
                            String reason = "same-session conflict: expected v"
                                + record.expectedVersion() + ", actual v" + state.version();
                            spool.rewriteWithUpdatedVersion(file, state.version(), reason);
                            logger.info("[FinalSaveReplay] Same-session retry for " + record.uuid()
                                + ": v" + record.expectedVersion() + " -> v" + state.version()
                                + " (attempt " + attemptNumber + "/"
                                + MAX_REPLAY_ATTEMPTS + ")");
                            blockedPlayers.add(record.uuid());
                            retained++;
                            rewritten++;
                        } catch (Exception e) {
                            retainBlocked(file, record.uuid(), blockedPlayers,
                                "REWRITE_FAILED: " + messageOf(e), e);
                            retained++;
                        }
                    } else {
                        retainBlocked(file, record.uuid(), blockedPlayers,
                            "MAX_RETRIES_EXCEEDED: same-session conflict after "
                                + MAX_REPLAY_ATTEMPTS + " attempts", null);
                        retained++;
                    }
                    continue;
                }

                if (!state.rowExists()) {
                    spool.moveToFailed(file, "ROW_NOT_FOUND: player_data row vanished");
                    failed++;
                    continue;
                }
                if (!state.isHeldBy(
                        record.serverName(), record.fencingToken(), record.lockSessionId())) {
                    String reason = "LOCK_NOT_OURS: expected server=" + record.serverName()
                        + " ft=" + record.fencingToken()
                        + " session=" + record.lockSessionId()
                        + ", actual server=" + state.lockedBy()
                        + " ft=" + state.fencingToken()
                        + " session=" + state.lockSessionId();
                    spool.moveToFailed(file, reason);
                    failed++;
                    continue;
                }

                // The lock is ours but the version did not advance. Keeping
                // this newest record pending is safer than applying an older
                // record and silently rolling the player back.
                retainBlocked(file, record.uuid(), blockedPlayers,
                    "VERSION_NOT_ADVANCED: expected v" + record.expectedVersion()
                        + " actual v" + state.version(), null);
                retained++;
            } catch (Exception e) {
                String reason = "UNVERIFIED_WAL_RECORD: " + messageOf(e);
                UUID recordUuid = record != null
                    ? record.uuid()
                    : spool.tryExtractUuid(file).orElse(null);
                spool.recordReplayError(reason);
                logger.log(Level.SEVERE,
                    "[FinalSaveReplay] Keeping unverified WAL record pending: " + file
                        + ". Older state will not be applied automatically.", e);
                if (recordUuid != null) {
                    blockedPlayers.add(recordUuid);
                } else {
                    // The owner cannot be identified, so stop the globally
                    // ordered pass rather than risk applying that player's
                    // older state later in this batch.
                    stopAfterUnknownCorruption = true;
                }
                retained++;
            }
        }

        spool.recordReplay();
        if (succeeded > 0 || failed > 0 || retained > 0) {
            logger.info("[FinalSaveReplay] Batch done: " + succeeded + " succeeded, "
                + failed + " failed, " + retained + " retained for retry.");
        }
        return rewritten;
    }

    private static void verifyPayload(FinalSaveSpoolRecord record) throws IOException {
        if (record.checksum() <= 0) {
            throw new IOException("WAL record has no verifiable payload checksum");
        }
        byte[] raw = CompressionUtil.unwrap(record.compressedBlob());
        if (!DatabaseManager.verifyChecksum(raw, record.checksum())) {
            throw new IOException("WAL payload checksum mismatch for " + record.uuid());
        }
    }

    private void retainBlocked(Path file, UUID uuid, Set<UUID> blockedPlayers,
                               String reason, Throwable cause) {
        blockedPlayers.add(uuid);
        spool.recordReplayError(reason);
        String message = "[FinalSaveReplay] Keeping newest WAL record pending for " + uuid
            + " (" + file.getFileName() + "): " + reason
            + ". Older records for this player are blocked to prevent rollback.";
        if (cause == null) {
            logger.severe(message);
        } else {
            logger.log(Level.SEVERE, message, cause);
        }
    }

    private void notifyReleased(UUID uuid) {
        if (lockReleasedCallback == null) return;
        try {
            lockReleasedCallback.accept(uuid);
        } catch (Exception e) {
            logger.log(Level.FINE,
                "[FinalSaveReplay] lock-released callback failed for " + uuid, e);
        }
    }

    private static String messageOf(Throwable error) {
        return error.getMessage() != null
            ? error.getMessage()
            : error.getClass().getSimpleName();
    }
}
