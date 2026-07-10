package com.fastsync.velocity;

import org.slf4j.Logger;
import org.yaml.snakeyaml.Yaml;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

/**
 * Loads and manages the proxy configuration file (proxy-config.yml).
 */
public class ProxyConfig {

    private final Path dataDirectory;
    private final Logger logger;

    // Status
    private long statusQueryTimeoutMs = 3000;

    // Debug
    private boolean debug = false;

    // Proxy-assisted preload WebSocket
    private boolean preloadEnabled = false;
    private String preloadBindHost = "127.0.0.1";
    private int preloadPort = 8765;
    private String preloadPath = "/fastsync/preload";
    private String preloadSharedSecret = "";
    private String preloadClusterId = "survival-main";
    private long preloadTimeoutMs = 5000;
    private boolean preloadAllowInsecureBind = false;

    public ProxyConfig(Path dataDirectory, Logger logger) {
        this.dataDirectory = dataDirectory;
        this.logger = logger;
    }

    public void load() {
        Path configPath = dataDirectory.resolve("proxy-config.yml");

        // Copy default config if not present
        if (!Files.exists(configPath)) {
            try (InputStream in = getClass().getResourceAsStream("/proxy-config.yml")) {
                if (in != null) {
                    Files.createDirectories(dataDirectory);
                    Files.copy(in, configPath);
                    logger.info("Created default proxy-config.yml at {}", configPath);
                }
            } catch (IOException e) {
                logger.warn("Failed to copy default proxy-config.yml", e);
            }
        }

        if (!Files.exists(configPath)) {
            logger.warn("proxy-config.yml not found, using defaults");
            return;
        }

        try (InputStream in = Files.newInputStream(configPath)) {
            Yaml yaml = new Yaml();
            Map<String, Object> root = yaml.load(in);

            if (root == null) return;

            Map<String, Object> status = getMap(root, "status");
            if (status != null) {
                statusQueryTimeoutMs = getLong(status, "query-timeout-ms", 3000);
            }

            Map<String, Object> preload = getMap(root, "preload");
            if (preload != null) {
                preloadEnabled = getBool(preload, "enabled", false);
                preloadBindHost = getString(preload, "bind-host", "127.0.0.1");
                preloadPort = getInt(preload, "port", 8765);
                preloadPath = getString(preload, "path", "/fastsync/preload");
                preloadSharedSecret = getString(preload, "shared-secret", "");
                preloadClusterId = getString(preload, "cluster-id", "survival-main");
                preloadTimeoutMs = getLong(preload, "timeout-ms", 5000);
                preloadAllowInsecureBind = getBool(preload, "allow-insecure-bind", false);
            }

            debug = getBool(root, "debug", false);

            validateRanges();
            validatePreload();

            logger.info("Proxy config loaded: status-timeout={}ms, preload={}, debug={}",
                statusQueryTimeoutMs, preloadEnabled, debug);

        } catch (Exception e) {
            logger.warn("Failed to load proxy-config.yml, using defaults", e);
        }
    }

    /** Keep the status-query scheduler delay bounded. */
    void validateRanges() {
        long configuredStatus = statusQueryTimeoutMs;
        statusQueryTimeoutMs = Math.max(100L, Math.min(statusQueryTimeoutMs, 60_000L));
        if (statusQueryTimeoutMs != configuredStatus) {
            logger.warn("status.query-timeout-ms must be 100-60000; using {}", statusQueryTimeoutMs);
        }
    }

    private void validatePreload() {
        preloadPort = Math.max(1, Math.min(preloadPort, 65_535));
        preloadTimeoutMs = Math.max(1_000L, Math.min(preloadTimeoutMs, 30_000L));
        if (preloadPath == null || !preloadPath.matches("/[A-Za-z0-9_./-]{1,127}")) {
            logger.warn("preload.path is invalid; using /fastsync/preload");
            preloadPath = "/fastsync/preload";
        }
        if (preloadClusterId == null
                || !preloadClusterId.matches("[A-Za-z0-9_.-]{1,64}")) {
            logger.warn("preload.cluster-id is invalid; disabling proxy preload");
            preloadEnabled = false;
        }
        if (preloadEnabled && (preloadSharedSecret == null
                || !preloadSharedSecret.matches("[\\x21-\\x7E]{32,256}"))) {
            logger.warn("preload.enabled=true requires a shared-secret with 32-256 printable ASCII characters; disabling preload");
            preloadEnabled = false;
        }
        if (preloadEnabled && !isLoopback(preloadBindHost) && !preloadAllowInsecureBind) {
            logger.warn("preload WebSocket is plaintext and bind-host is not loopback; "
                + "disabling preload. Bind to loopback behind a TLS reverse proxy, or set "
                + "preload.allow-insecure-bind=true only on a trusted private network");
            preloadEnabled = false;
        }
    }

    private static boolean isLoopback(String host) {
        if (host == null) return false;
        String normalized = host.trim().toLowerCase(java.util.Locale.ROOT);
        return normalized.equals("localhost") || normalized.equals("::1")
            || normalized.equals("[::1]") || normalized.startsWith("127.");
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> getMap(Map<String, Object> parent, String key) {
        Object val = parent.get(key);
        return val instanceof Map ? (Map<String, Object>) val : null;
    }

    private boolean getBool(Map<String, Object> map, String key, boolean def) {
        Object val = map.get(key);
        return val instanceof Boolean ? (Boolean) val : def;
    }

    private long getLong(Map<String, Object> map, String key, long def) {
        Object val = map.get(key);
        if (val instanceof Number) return ((Number) val).longValue();
        return def;
    }

    private int getInt(Map<String, Object> map, String key, int def) {
        Object val = map.get(key);
        return val instanceof Number ? ((Number) val).intValue() : def;
    }

    private String getString(Map<String, Object> map, String key, String def) {
        Object val = map.get(key);
        return val instanceof String ? (String) val : def;
    }

    // Getters
    public long getStatusQueryTimeoutMs() { return statusQueryTimeoutMs; }
    public boolean isDebug() { return debug; }
    public void setDebug(boolean debug) { this.debug = debug; }
    public boolean isPreloadEnabled() { return preloadEnabled; }
    public String getPreloadBindHost() { return preloadBindHost; }
    public int getPreloadPort() { return preloadPort; }
    public String getPreloadPath() { return preloadPath; }
    public String getPreloadSharedSecret() { return preloadSharedSecret; }
    public String getPreloadClusterId() { return preloadClusterId; }
    public long getPreloadTimeoutMs() { return preloadTimeoutMs; }
    public boolean isPreloadAllowInsecureBind() { return preloadAllowInsecureBind; }
}
