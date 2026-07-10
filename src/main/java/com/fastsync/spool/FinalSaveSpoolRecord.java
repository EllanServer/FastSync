package com.fastsync.spool;

import java.util.UUID;

/**
 * Immutable record representing a final-save that was spooled to disk because
 * the final-save executor queue was full.
 *
 * <p>Stores the compressed Blob (not PlayerData) so replay does not need
 * Bukkit API access. The envelope version is intentionally tied to the player
 * payload generation so an old Blob can never be replayed into a new schema.
 */
public record FinalSaveSpoolRecord(
    int formatVersion,
    UUID uuid,
    String clusterId,
    String serverName,
    String lockSessionId,
    long expectedVersion,
    long fencingToken,
    long checksum,
    byte[] compressedBlob,
    String saveKind,
    long createdAt,
    int attempts,
    String lastError
) {
    /** Generation 3 carries only bulk-item player payloads. */
    public static final int CURRENT_FORMAT = 3;
}
