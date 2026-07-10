package com.fastsync.listeners;

import com.fastsync.FastSync;
import com.fastsync.sync.SyncManager;
import com.fastsync.preload.PreloadCoordinator;
import net.kyori.adventure.text.serializer.legacy.LegacyComponentSerializer;
import org.bukkit.event.EventHandler;
import org.bukkit.event.EventPriority;
import org.bukkit.event.Listener;
import org.bukkit.event.player.AsyncPlayerPreLoginEvent;
import org.bukkit.event.player.PlayerJoinEvent;
import org.bukkit.event.player.PlayerQuitEvent;

import java.util.UUID;

/**
 * Player event listener for synchronization.
 *
 * Key design: data is loaded during AsyncPlayerPreLoginEvent (before the player
 * actually joins), preventing the item duplication bugs that occur when data
 * is loaded after the player has already entered the server.
 */
public class PlayerListener implements Listener {

    private static final LegacyComponentSerializer LEGACY = LegacyComponentSerializer.legacyAmpersand();

    private final FastSync plugin;
    private final SyncManager syncManager;
    private final PreloadCoordinator preloadCoordinator;

    public PlayerListener(FastSync plugin, SyncManager syncManager) {
        this(plugin, syncManager, null);
    }

    public PlayerListener(FastSync plugin, SyncManager syncManager,
                          PreloadCoordinator preloadCoordinator) {
        this.plugin = plugin;
        this.syncManager = syncManager;
        this.preloadCoordinator = preloadCoordinator;
    }

    /**
     * Load player data during the async pre-login phase.
     * This blocks the login until data is loaded, ensuring data is ready
     * before the player enters the server.
     */
    @EventHandler(priority = EventPriority.LOWEST)
    public void onPreLogin(AsyncPlayerPreLoginEvent event) {
        // Skip if already disallowed by another plugin
        if (event.getLoginResult() != AsyncPlayerPreLoginEvent.Result.ALLOWED) {
            return;
        }

        UUID uuid = event.getUniqueId();

        boolean preloaded = preloadCoordinator != null
            && preloadCoordinator.beforeLogin(uuid) == PreloadCoordinator.LoginDecision.PRELOADED;
        SyncManager.LoadResult result = preloaded
            ? SyncManager.LoadResult.success()
            : syncManager.loadPlayerData(uuid);

        if (!result.isSuccess()) {
            var config = plugin.getConfigManager();
            if (result.getStatus() == SyncManager.LoadResult.Status.LOCKED) {
                event.disallow(
                    AsyncPlayerPreLoginEvent.Result.KICK_OTHER,
                    LEGACY.deserialize(config.getLockTimeoutKickMessage())
                );
            } else if (result.getStatus() == SyncManager.LoadResult.Status.BUSY) {
                event.disallow(
                    AsyncPlayerPreLoginEvent.Result.KICK_OTHER,
                    LEGACY.deserialize(config.getBusyKickMessage())
                );
            } else {
                plugin.getLogger().warning("Failed to load data for " + uuid + ": " + result.getMessage());
                event.disallow(
                    AsyncPlayerPreLoginEvent.Result.KICK_OTHER,
                    LEGACY.deserialize(config.getLoadFailKickMessage())
                );
            }
        }
        if (preloadCoordinator != null) {
            preloadCoordinator.afterPreLogin(uuid, result.isSuccess());
        }
    }

    @EventHandler(priority = EventPriority.MONITOR)
    public void onPreLoginMonitor(AsyncPlayerPreLoginEvent event) {
        if (event.getLoginResult() == AsyncPlayerPreLoginEvent.Result.ALLOWED) {
            return;
        }
        UUID uuid = event.getUniqueId();
        if (preloadCoordinator != null) {
            preloadCoordinator.abortLogin(uuid);
        } else if (syncManager.hasPendingPreload(uuid)) {
            // A later plugin denied the login after FastSync acquired the lock.
            // No PlayerQuitEvent is guaranteed in this phase, so release now.
            syncManager.discardPendingPreload(uuid, "pre-login denied by another plugin");
        }
    }

    /**
     * Apply loaded player data when the player joins.
     * Must be LOWEST priority so data is applied before other plugins interact.
     */
    @EventHandler(priority = EventPriority.LOWEST)
    public void onJoin(PlayerJoinEvent event) {
        try {
            syncManager.applyPlayerData(event.getPlayer());
        } finally {
            if (preloadCoordinator != null) {
                preloadCoordinator.onJoin(event.getPlayer().getUniqueId());
            }
        }
    }

    /**
     * Collect and save player data when the player quits.
     * Uses HIGHEST priority so other plugins can process quit first.
     */
    @EventHandler(priority = EventPriority.HIGHEST)
    public void onQuit(PlayerQuitEvent event) {
        var player = event.getPlayer();
        try {
            if (preloadCoordinator != null
                    && preloadCoordinator.onQuit(player.getUniqueId())) {
                return;
            }
            syncManager.collectAndSavePlayerData(player);
        } finally {
            // A player can leave from the death screen without respawning.
            // Collection is synchronous even though persistence is not, so the
            // event-derived respawn snapshot is no longer needed at this point.
            syncManager.clearDeathState(player.getUniqueId());
        }
    }
}
