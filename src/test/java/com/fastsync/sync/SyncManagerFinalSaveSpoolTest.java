package com.fastsync.sync;

import com.fastsync.FastSync;
import com.fastsync.config.ConfigManager;
import com.fastsync.data.PlayerData;
import com.fastsync.database.DatabaseManager;
import com.fastsync.serialization.CompressionUtil;
import com.fastsync.spool.EncodedFinalSave;
import com.fastsync.spool.FinalSaveSpool;
import com.fastsync.spool.FinalSaveSpoolRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.reflect.Field;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.UUID;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class SyncManagerFinalSaveSpoolTest {

    @TempDir
    Path tempDir;

    @Test
    void retryableFinalSaveFailureIsSpooledWithCurrentCasMetadata() throws Exception {
        ConfigManager config = mock(ConfigManager.class);
        when(config.getClusterId()).thenReturn("cluster-a");
        when(config.getServerName()).thenReturn("server-a");
        when(config.getCompressionMinSize()).thenReturn(0);
        when(config.getLockTimeout()).thenReturn(60);

        SyncManager manager = new SyncManager(plugin(), config, mock(DatabaseManager.class));
        FinalSaveSpool spool = new FinalSaveSpool(
            Logger.getLogger("final-save-spool-test"), tempDir, false, 10, 1_000_000, 7);
        setSpool(manager, spool);

        UUID uuid = UUID.randomUUID();
        PlayerData data = new PlayerData();
        data.setVersion(12);
        data.setFencingToken(34);

        boolean spooled = manager.spoolRetryableFinalSave(
            uuid, data, SyncManager.SaveKind.QUIT,
            SyncManager.SaveResult.error("db down", SyncManager.SaveFailureReason.DB_UNAVAILABLE),
            "session-a", "test DB failure");

        assertTrue(spooled);
        assertEquals(1, spool.getPendingCount());
        FinalSaveSpoolRecord record = spool.read(spool.listPending(1).getFirst());
        assertEquals(uuid, record.uuid());
        assertEquals("cluster-a", record.clusterId());
        assertEquals("server-a", record.serverName());
        assertEquals("session-a", record.lockSessionId());
        assertEquals(12, record.expectedVersion());
        assertEquals(34, record.fencingToken());
        assertEquals("QUIT", record.saveKind());
    }

    @Test
    void databaseFailureInFinalSavePathIsAutomaticallySpooled() throws Exception {
        ConfigManager config = mock(ConfigManager.class);
        when(config.getClusterId()).thenReturn("cluster-a");
        when(config.getServerName()).thenReturn("server-a");
        when(config.getCompressionMinSize()).thenReturn(0);
        when(config.getLockTimeout()).thenReturn(60);

        DatabaseManager database = mock(DatabaseManager.class);
        when(database.saveDataAndReleaseLockClearComponents(
                any(UUID.class), any(byte[].class), anyLong(), anyLong(), anyLong(),
                eq("server-a"), eq("session-a")))
            .thenThrow(new SQLException("database offline", "08006"));

        SyncManager manager = new SyncManager(plugin(), config, database);
        FinalSaveSpool spool = new FinalSaveSpool(
            Logger.getLogger("final-save-spool-test"), tempDir, false, 10, 1_000_000, 7);
        setSpool(manager, spool);

        @SuppressWarnings("unchecked")
        ConcurrentHashMap<UUID, String> sessions =
            (ConcurrentHashMap<UUID, String>) getField(manager, "playerLockSessions");
        UUID uuid = UUID.randomUUID();
        sessions.put(uuid, "session-a");

        PlayerData data = new PlayerData();
        data.setVersion(12);
        data.setFencingToken(34);

        SyncManager.SaveResult result = manager.persistFinalSaveWithSpool(
            uuid, data, SyncManager.SaveKind.QUIT,
            com.fastsync.sync.dirty.ComponentDirtyMask.DirtySnapshot.EMPTY,
            "integration test failure");

        assertFalse(result.success());
        assertEquals(SyncManager.SaveFailureReason.DB_UNAVAILABLE, result.failureReason());
        assertEquals(1, spool.getPendingCount());
        FinalSaveSpoolRecord record = spool.read(spool.listPending(1).getFirst());
        assertEquals(12, record.expectedVersion());
        assertEquals(34, record.fencingToken());
        assertEquals("session-a", record.lockSessionId());
    }

    @Test
    void fencingConflictIsNeverSpooled() throws Exception {
        ConfigManager config = mock(ConfigManager.class);
        SyncManager manager = new SyncManager(plugin(), config, mock(DatabaseManager.class));
        FinalSaveSpool spool = new FinalSaveSpool(
            Logger.getLogger("final-save-spool-test"), tempDir, false, 10, 1_000_000, 7);
        setSpool(manager, spool);

        boolean spooled = manager.spoolRetryableFinalSave(
            UUID.randomUUID(), new PlayerData(), SyncManager.SaveKind.QUIT,
            SyncManager.SaveResult.conflict(1, 2, 10, SyncManager.SaveFailureReason.FENCING_MISMATCH),
            "session-a", "test conflict");

        assertFalse(spooled);
        assertEquals(0, spool.getPendingCount());
    }

    @Test
    void productionStartupFailsClosedWhenSpoolCannotInitialize() throws Exception {
        Path dataFile = tempDir.resolve("not-a-directory");
        Files.writeString(dataFile, "block directory creation");

        FastSync plugin = plugin();
        when(plugin.getDataFolder()).thenReturn(dataFile.toFile());

        ConfigManager config = mock(ConfigManager.class);
        when(config.getPoolSize()).thenReturn(10);
        when(config.getQueueCapacity()).thenReturn(16);
        when(config.getFinalSaveThreads()).thenReturn(2);
        when(config.getFinalSaveQueueCapacity()).thenReturn(1024);
        when(config.isFinalSaveSpoolEnabled()).thenReturn(true);
        when(config.getFinalSaveSpoolDir()).thenReturn("spool");
        when(config.getFinalSaveSpoolMaxFiles()).thenReturn(10);
        when(config.getFinalSaveSpoolMaxBytes()).thenReturn(1_000_000L);
        when(config.getFinalSaveSpoolRetainFailedDays()).thenReturn(7);
        when(config.isFinalSaveSpoolFsync()).thenReturn(false);
        when(config.isProductionEnabled()).thenReturn(true);

        SyncManager manager = new SyncManager(plugin, config, mock(DatabaseManager.class));

        IllegalStateException error = assertThrows(IllegalStateException.class, manager::initialize);
        assertTrue(error.getMessage().contains("Refusing to start"));
        assertNull(getField(manager, "asyncExecutor"));
        assertNull(getField(manager, "finalSaveExecutor"));
    }

    @Test
    void productionStartupFailsClosedWhenWalCannotBeReplayed() throws Exception {
        Path dataDir = tempDir.resolve("plugin-data");
        Path spoolDir = dataDir.resolve("spool");
        Files.createDirectories(dataDir);

        byte[] raw = new byte[]{1, 2, 3, 4};
        FinalSaveSpool seed = new FinalSaveSpool(
            Logger.getLogger("startup-wal-test"), spoolDir, false, 10, 1_000_000, 7);
        seed.append(new EncodedFinalSave(
            UUID.randomUUID(), "cluster-a", "server-a", "session-a", 1, 7,
            DatabaseManager.computeChecksum(raw), CompressionUtil.wrap(raw, 0),
            "QUIT", System.currentTimeMillis()));

        FastSync plugin = plugin();
        when(plugin.getDataFolder()).thenReturn(dataDir.toFile());

        ConfigManager config = mock(ConfigManager.class);
        when(config.isFinalSaveSpoolEnabled()).thenReturn(true);
        when(config.getFinalSaveSpoolDir()).thenReturn("spool");
        when(config.getFinalSaveSpoolMaxFiles()).thenReturn(10);
        when(config.getFinalSaveSpoolMaxBytes()).thenReturn(1_000_000L);
        when(config.getFinalSaveSpoolRetainFailedDays()).thenReturn(7);
        when(config.isFinalSaveSpoolFsync()).thenReturn(false);
        when(config.isFinalSaveSpoolReplayOnStartup()).thenReturn(true);
        when(config.getFinalSaveSpoolReplayBatchSize()).thenReturn(10);
        when(config.getFinalSaveSpoolReplayIntervalTicks()).thenReturn(100L);
        when(config.getServerName()).thenReturn("server-a");
        when(config.isProductionEnabled()).thenReturn(true);

        DatabaseManager database = mock(DatabaseManager.class);
        when(database.getClusterId()).thenReturn("cluster-a");
        when(database.saveDataAndReleaseLockClearComponents(
            any(), any(), anyLong(), anyLong(), anyLong(), any(), any()))
            .thenThrow(new SQLException("database unavailable", "08006"));

        SyncManager manager = new SyncManager(plugin, config, database);

        assertThrows(IllegalStateException.class, manager::initialize);
        assertNull(getField(manager, "asyncExecutor"));
        assertNull(getField(manager, "finalSaveExecutor"));
    }

    @Test
    void saveFailureClassificationOnlyRetriesDatabaseErrors() {
        assertEquals(SyncManager.SaveFailureReason.DB_UNAVAILABLE,
            SyncManager.classifySaveException(
                new RuntimeException("wrapped", new SQLException("db down"))));
        assertEquals(SyncManager.SaveFailureReason.SERIALIZATION_ERROR,
            SyncManager.classifySaveException(new IOException("cannot encode")));
        assertEquals(SyncManager.SaveFailureReason.SERIALIZATION_ERROR,
            SyncManager.classifySaveException(
                new com.fastsync.serialization.CorruptDataException("bad compressed frame")));
        assertEquals(SyncManager.SaveFailureReason.SERIALIZATION_ERROR,
            SyncManager.classifySaveException(
                new com.fastsync.serialization.ItemSerializationException("bad item")));
        assertEquals(SyncManager.SaveFailureReason.UNKNOWN,
            SyncManager.classifySaveException(new IllegalStateException("unexpected")));
    }

    private FastSync plugin() {
        FastSync plugin = mock(FastSync.class);
        when(plugin.getLogger()).thenReturn(Logger.getLogger("final-save-spool-test"));
        return plugin;
    }

    private static void setField(Object target, String name, Object value) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }

    private static Object getField(Object target, String name) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    /** Set the spool on the FinalSaveStats delegate inside SyncManager. */
    private static void setSpool(SyncManager manager, FinalSaveSpool spool) throws Exception {
        FinalSaveStats stats = (FinalSaveStats) getField(manager, "finalSaveStats");
        stats.setSpool(spool);
    }
}
