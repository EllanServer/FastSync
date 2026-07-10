package com.fastsync.sync;

import com.fastsync.FastSync;
import com.fastsync.config.ConfigManager;
import com.fastsync.database.DatabaseManager;
import com.fastsync.database.LockResult;
import com.fastsync.data.PlayerData;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class SyncManagerHandoffRollbackTest {

    private ConfigManager config;
    private DatabaseManager database;
    private SyncManager manager;

    @BeforeEach
    void setUp() {
        FastSync plugin = mock(FastSync.class);
        when(plugin.getLogger()).thenReturn(Logger.getLogger("handoff-rollback-test"));
        config = mock(ConfigManager.class);
        when(config.getServerName()).thenReturn("source");
        when(config.getLockRetryIntervalMs()).thenReturn(10L);
        database = mock(DatabaseManager.class);
        manager = new SyncManager(plugin, config, database);
    }

    @Test
    void reacquiresMatchingVersionBeforeResumingSource() throws Exception {
        UUID uuid = UUID.randomUUID();
        releasedVersions().put(uuid, 12L);
        when(database.acquireLock(eq(uuid), eq("source"), any()))
            .thenReturn(LockResult.success(77L));
        when(database.loadPlayerDataRow(uuid)).thenReturn(
            new DatabaseManager.PlayerDataRow(new byte[] { 1 }, 12, 0, 0, 3, 4));

        SyncManager.HandoffResumeResult result = manager.resumeSourceAfterHandoff(
            uuid, 12, System.currentTimeMillis() + 1000);

        assertTrue(result.success());
        assertEquals(77L, result.fencingToken());
        assertEquals(77L, map("playerFencingTokens").get(uuid));
        assertTrue(map("activePlayers").containsKey(uuid));
        assertFalse(releasedVersions().containsKey(uuid));
    }

    @Test
    void rejectsVersionAdvanceAndReleasesNewlyAcquiredLock() throws Exception {
        UUID uuid = UUID.randomUUID();
        releasedVersions().put(uuid, 12L);
        when(database.acquireLock(eq(uuid), eq("source"), any()))
            .thenReturn(LockResult.success(78L));
        when(database.loadPlayerDataRow(uuid)).thenReturn(
            new DatabaseManager.PlayerDataRow(new byte[] { 1 }, 13, 0, 0, 0, 0));
        when(database.releaseLock(eq(uuid), eq("source"), eq(78L), any()))
            .thenReturn(true);

        SyncManager.HandoffResumeResult result = manager.resumeSourceAfterHandoff(
            uuid, 12, System.currentTimeMillis() + 1000);

        assertFalse(result.success());
        verify(database).releaseLock(eq(uuid), eq("source"), eq(78L), any());
        assertFalse(map("activePlayers").containsKey(uuid));
    }

    @Test
    void pendingExistingPlayerExposesVersionAndTokenBeforeJoin() throws Exception {
        UUID uuid = UUID.randomUUID();
        PlayerData data = new PlayerData();
        data.setVersion(42L);
        data.setFencingToken(91L);
        pendingData().put(uuid, data);

        assertEquals(42L, manager.getPendingVersion(uuid));
        assertEquals(91L, manager.getPendingFencingToken(uuid));
    }

    @Test
    void failedTargetReleaseKeepsTokenAndPendingDataForRetry() throws Exception {
        UUID uuid = UUID.randomUUID();
        PlayerData data = new PlayerData();
        data.setVersion(4L);
        data.setFencingToken(55L);
        pendingData().put(uuid, data);
        map("playerFencingTokens").put(uuid, 55L);
        map("playerLockSessions").put(uuid, "target-session");
        when(database.releaseLock(uuid, "source", 55L, "target-session"))
            .thenReturn(false);
        when(database.getLockState(uuid)).thenReturn(
            new DatabaseManager.LockState(4L, 55L, "source", "target-session", true));

        assertFalse(manager.discardPendingPreload(uuid, "test release failure"));
        assertTrue(pendingData().containsKey(uuid));
        assertEquals(55L, map("playerFencingTokens").get(uuid));
        assertEquals("target-session", map("playerLockSessions").get(uuid));
    }

    @Test
    void pendingPreloadLockBecomesInvalidAfterHeartbeatProvesLoss() throws Exception {
        UUID uuid = UUID.randomUUID();
        PlayerData data = new PlayerData();
        data.setVersion(8L);
        data.setFencingToken(63L);
        pendingData().put(uuid, data);
        map("playerFencingTokens").put(uuid, 63L);
        map("playerLockSessions").put(uuid, "pending-session");

        assertTrue(manager.markPendingPreloadLock(uuid, 8L, 63L));
        assertTrue(manager.isPendingPreloadLockValid(uuid, 8L, 63L));
        manager.heartbeatOnlinePlayers();
        verify(database).refreshLockBatch(
            argThat(players -> Long.valueOf(63L).equals(players.get(uuid))),
            any(), eq("source"), any());

        set("lostPreloadLocks").add(uuid);
        assertFalse(manager.isPendingPreloadLockValid(uuid, 8L, 63L));
    }

    @Test
    void staleTransferCleanupCannotClearNewerLocalSession() throws Exception {
        UUID uuid = UUID.randomUUID();
        PlayerData newer = new PlayerData();
        newer.setVersion(10L);
        newer.setFencingToken(99L);
        pendingData().put(uuid, newer);
        map("playerFencingTokens").put(uuid, 99L);
        map("playerLockSessions").put(uuid, "new-session");
        when(database.releaseLock(uuid, "source", 55L, "old-session"))
            .thenReturn(false);
        when(database.getLockState(uuid)).thenReturn(
            new DatabaseManager.LockState(10L, 99L, "source", "new-session", true));

        assertTrue(manager.discardPendingPreload(
            uuid, 55L, "old-session", "stale transfer timeout"));
        assertTrue(pendingData().containsKey(uuid));
        assertEquals(99L, map("playerFencingTokens").get(uuid));
        assertEquals("new-session", map("playerLockSessions").get(uuid));
        verify(database).releaseLock(uuid, "source", 55L, "old-session");
    }

    @SuppressWarnings("unchecked")
    private Map<UUID, PlayerData> pendingData() throws Exception {
        return (Map<UUID, PlayerData>) field("pendingData").get(manager);
    }

    @SuppressWarnings("unchecked")
    private Map<UUID, Long> releasedVersions() throws Exception {
        return (Map<UUID, Long>) field("handoffReleasedVersions").get(manager);
    }

    @SuppressWarnings("unchecked")
    private Map<UUID, Object> map(String name) throws Exception {
        return (Map<UUID, Object>) field(name).get(manager);
    }

    @SuppressWarnings("unchecked")
    private Set<UUID> set(String name) throws Exception {
        return (Set<UUID>) field(name).get(manager);
    }

    private static Field field(String name) throws Exception {
        Field field = SyncManager.class.getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }
}
