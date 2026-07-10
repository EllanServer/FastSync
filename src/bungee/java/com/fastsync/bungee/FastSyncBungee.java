package com.fastsync.bungee;

import com.fastsync.velocity.PreloadWebSocketServer;
import com.fastsync.velocity.ProxyConfig;
import com.fastsync.velocity.ProxyPreloadCoordinator;
import net.md_5.bungee.api.config.ServerInfo;
import net.md_5.bungee.api.connection.ProxiedPlayer;
import net.md_5.bungee.api.event.PlayerDisconnectEvent;
import net.md_5.bungee.api.event.ServerConnectEvent;
import net.md_5.bungee.api.event.ServerConnectedEvent;
import net.md_5.bungee.api.plugin.Listener;
import net.md_5.bungee.api.plugin.Plugin;
import net.md_5.bungee.event.EventHandler;
import net.md_5.bungee.event.EventPriority;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/** BungeeCord/Waterfall adapter for the shared FastSync preload transaction engine. */
public final class FastSyncBungee extends Plugin implements Listener {

    private final ConcurrentHashMap<UUID, Bypass> bypasses = new ConcurrentHashMap<>();
    private Logger log;
    private ProxyConfig config;
    private ProxyPreloadCoordinator coordinator;
    private PreloadWebSocketServer webSocketServer;

    @Override
    public void onEnable() {
        log = LoggerFactory.getLogger("FastSync-Bungee");
        config = new ProxyConfig(getDataFolder().toPath(), log);
        config.load();
        if (!config.isPreloadEnabled()) {
            getLogger().warning("FastSync Bungee preload is disabled; normal backend synchronization is unchanged.");
            return;
        }
        try {
            coordinator = new ProxyPreloadCoordinator(config, log);
            webSocketServer = new PreloadWebSocketServer(config, log, coordinator);
            coordinator.setTransport(webSocketServer);
            webSocketServer.start();
            getProxy().getPluginManager().registerListener(this, this);
            getLogger().info("FastSync Bungee preload enabled.");
        } catch (RuntimeException failure) {
            getLogger().log(java.util.logging.Level.SEVERE,
                "Failed to start Bungee preload; normal backend synchronization remains active.", failure);
            shutdownPreload();
        }
    }

    @Override
    public void onDisable() {
        shutdownPreload();
        bypasses.clear();
    }

    @EventHandler(priority = EventPriority.HIGHEST)
    public void onServerConnect(ServerConnectEvent event) {
        ProxyPreloadCoordinator activeCoordinator = coordinator;
        if (event.isCancelled() || activeCoordinator == null) return;
        ProxiedPlayer player = event.getPlayer();
        if (player.getServer() == null) return; // Initial login uses the normal path.

        String source = player.getServer().getInfo().getName();
        ServerInfo target = event.getTarget();
        String targetName = target.getName();
        UUID uuid = player.getUniqueId();

        Bypass bypass = bypasses.remove(uuid);
        if (bypass != null && bypass.target.equals(targetName)
                && bypass.expiresAt >= System.currentTimeMillis()) {
            return;
        }
        if (!activeCoordinator.canPreload(source, targetName)) return;

        // Bungee events cannot be suspended like Velocity EventTask. Cancel
        // this attempt, run the transaction asynchronously, then issue one
        // guarded replacement connection through the original Bungee API.
        event.setCancelled(true);
        ServerConnectEvent.Reason reason = event.getReason();
        activeCoordinator.prepare(uuid, source, targetName).whenComplete((proceed, failure) ->
            getProxy().getScheduler().runAsync(this, () -> {
                if (failure != null) {
                    getLogger().log(java.util.logging.Level.WARNING,
                        "Preload coordinator failed unexpectedly; using normal backend sync.", failure);
                } else if (!Boolean.TRUE.equals(proceed)) {
                    return;
                }
                if (!player.isConnected()) {
                    activeCoordinator.playerDisconnected(uuid);
                    return;
                }
                bypasses.put(uuid, new Bypass(targetName, System.currentTimeMillis() + 5000L));
                player.connect(target, (success, connectFailure) -> {
                    if (connectFailure != null || !Boolean.TRUE.equals(success)) {
                        activeCoordinator.transferFailed(uuid, "Bungee backend connection failed");
                    }
                }, reason);
            }));
    }

    @EventHandler
    public void onServerConnected(ServerConnectedEvent event) {
        if (coordinator != null) {
            coordinator.arrived(event.getPlayer().getUniqueId(), event.getServer().getInfo().getName());
        }
    }

    @EventHandler
    public void onPlayerDisconnect(PlayerDisconnectEvent event) {
        UUID uuid = event.getPlayer().getUniqueId();
        bypasses.remove(uuid);
        if (coordinator != null) coordinator.playerDisconnected(uuid);
    }

    private void shutdownPreload() {
        if (coordinator != null) {
            coordinator.close();
            coordinator = null;
        }
        if (webSocketServer != null) {
            webSocketServer.close();
            webSocketServer = null;
        }
    }

    private record Bypass(String target, long expiresAt) {}
}
