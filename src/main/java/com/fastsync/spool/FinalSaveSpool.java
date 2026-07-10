package com.fastsync.spool;

import com.fastsync.serialization.CompressionUtil;

import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Disk-backed write-ahead log for final saves rejected by the executor. */
public final class FinalSaveSpool {

    private static final String MAGIC = "FASTSYNC_FINAL_SPOOL";
    private static final String FILE_SUFFIX = ".fspool";
    private static final String ATOMIC_PROBE_CONTENT = "FASTSYNC_ATOMIC_MOVE_PROBE";
    private static final String ATOMIC_PROBE_OLD_CONTENT = "FASTSYNC_ATOMIC_MOVE_PROBE_OLD";
    private static final int RETAIN_DONE_DAYS = 1;
    private static final DateTimeFormatter FILE_TS =
        DateTimeFormatter.ofPattern("yyyyMMdd'T'HHmmssSSS'Z'").withZone(ZoneOffset.UTC);
    private static final Pattern APPEND_TEMP_PATTERN = Pattern.compile(
        "^(.+\\.fspool)\\.[0-9a-fA-F-]{36}\\.tmp$");
    private static final Pattern REWRITE_TEMP_PATTERN = Pattern.compile(
        "^(.+\\.fspool)\\.[0-9a-fA-F-]{36}\\.rewrite\\.tmp$");
    private static final Pattern ATOMIC_PROBE_PATTERN = Pattern.compile(
        "^\\.atomic_probe\\.[0-9a-fA-F-]{36}\\.(?:tmp|fspool)$");

    private final Logger logger;
    private final Path pendingDir;
    private final Path failedDir;
    private final Path doneDir;
    private final boolean fsync;
    private final boolean requireDirectoryFsync;
    private final long maxFiles;
    private final long maxBytes;
    private final int retainFailedDays;
    private final AtomicLong fileSequence = new AtomicLong();

    private final AtomicLong pendingCount = new AtomicLong();
    private final AtomicLong failedCount = new AtomicLong();
    private final AtomicLong totalBytes = new AtomicLong();
    private volatile long lastReplayAt;
    private volatile String lastError;

    public FinalSaveSpool(Logger logger, Path baseDir, boolean fsync) throws IOException {
        this(logger, baseDir, fsync, Long.MAX_VALUE, Long.MAX_VALUE, 0, false);
    }

    public FinalSaveSpool(Logger logger, Path baseDir, boolean fsync,
                          long maxFiles, long maxBytes, int retainFailedDays) throws IOException {
        this(logger, baseDir, fsync, maxFiles, maxBytes, retainFailedDays, false);
    }

    public FinalSaveSpool(Logger logger, Path baseDir, boolean fsync,
                          long maxFiles, long maxBytes, int retainFailedDays,
                          boolean requireDirectoryFsync) throws IOException {
        this.logger = logger;
        this.pendingDir = baseDir.resolve("pending");
        this.failedDir = baseDir.resolve("failed");
        this.doneDir = baseDir.resolve("done");
        this.fsync = fsync;
        this.requireDirectoryFsync = requireDirectoryFsync;
        this.maxFiles = Math.max(1, maxFiles);
        this.maxBytes = Math.max(1, maxBytes);
        this.retainFailedDays = Math.max(0, retainFailedDays);

        Files.createDirectories(pendingDir);
        Files.createDirectories(failedDir);
        Files.createDirectories(doneDir);
        validateAtomicMoveSupport();
        fsyncDirectory(pendingDir);
        fsyncDirectory(failedDir);
        fsyncDirectory(doneDir);
        recoverOrphanedTempFiles();
        cleanupExpiredFailed();
        cleanupExpiredDone();
        scanExistingFiles();

        logger.info("[FinalSaveSpool] Initialized: " + pendingCount.get() + " pending files, "
            + totalBytes.get() + " bytes, " + failedCount.get() + " failed files. dir="
            + baseDir + " fsync=" + fsync + " limits=" + this.maxFiles + " files/"
            + this.maxBytes + " bytes strictDirectoryFsync=" + requireDirectoryFsync);
    }

    /**
     * Recover complete temp records left by a process crash between fsync and
     * the final atomic rename. Ignoring these files can discard the only copy
     * of a player's final state even though the WAL payload reached disk.
     */
    private void recoverOrphanedTempFiles() throws IOException {
        List<Path> tempFiles;
        try (var stream = Files.list(pendingDir)) {
            tempFiles = stream
                .filter(Files::isRegularFile)
                .filter(path -> {
                    String name = path.getFileName().toString();
                    return name.endsWith(".tmp")
                        || ATOMIC_PROBE_PATTERN.matcher(name).matches();
                })
                .sorted()
                .toList();
        }

        for (Path temp : tempFiles) {
            String name = temp.getFileName().toString();
            if (ATOMIC_PROBE_PATTERN.matcher(name).matches()) {
                String content = Files.readString(
                    temp, java.nio.charset.StandardCharsets.UTF_8);
                if (!ATOMIC_PROBE_CONTENT.equals(content)
                        && !ATOMIC_PROBE_OLD_CONTENT.equals(content)) {
                    throw new IOException("Unexpected content in final-save WAL atomic probe: "
                        + temp + ". Refusing to delete a file that may contain player data.");
                }
                Files.deleteIfExists(temp);
                fsyncDirectory(pendingDir);
                logger.warning("[FinalSaveSpool] Removed crash-left atomic-move probe: "
                    + temp.getFileName());
                continue;
            }

            Matcher rewrite = REWRITE_TEMP_PATTERN.matcher(name);
            if (rewrite.matches()) {
                recoverRewriteTemp(temp, pendingDir.resolve(rewrite.group(1)));
                continue;
            }

            Matcher append = APPEND_TEMP_PATTERN.matcher(name);
            if (append.matches()) {
                recoverAppendTemp(temp, pendingDir.resolve(append.group(1)));
                continue;
            }

            throw new IOException("Unknown temp file in final-save WAL: " + temp
                + ". Refusing to ignore a file that may contain player data.");
        }
    }

    private void recoverAppendTemp(Path temp, Path intendedTarget) throws IOException {
        FinalSaveSpoolRecord record;
        try {
            record = read(temp);
        } catch (IOException e) {
            throw new IOException("Incomplete or corrupt final-save WAL temp file: " + temp
                + ". Preserve it for manual recovery; startup cannot continue safely.", e);
        }

        Path target = Files.exists(intendedTarget)
            ? recoveredPath(record)
            : intendedTarget;
        commitPendingAtomically(temp, target);
        fsyncDirectory(pendingDir);
        logger.warning("[FinalSaveSpool] Recovered crash-left WAL temp file: "
            + temp.getFileName() + " -> " + target.getFileName());
    }

    private void recoverRewriteTemp(Path temp, Path original) throws IOException {
        try {
            read(temp);
        } catch (IOException e) {
            if (Files.exists(original)) {
                Files.deleteIfExists(temp);
                fsyncDirectory(pendingDir);
                logger.log(Level.WARNING,
                    "[FinalSaveSpool] Removed incomplete retry temp; original WAL record is intact: "
                        + original.getFileName(), e);
                return;
            }
            throw new IOException("Corrupt retry temp has no original WAL record: " + temp, e);
        }

        replacePendingAtomically(temp, original);
        fsyncDirectory(pendingDir);
        logger.warning("[FinalSaveSpool] Recovered crash-left WAL retry temp: "
            + temp.getFileName() + " -> " + original.getFileName());
    }

    private Path recoveredPath(FinalSaveSpoolRecord record) {
        long sequence = fileSequence.incrementAndGet();
        String fileName = FILE_TS.format(Instant.ofEpochMilli(record.createdAt()))
            + "_" + String.format(java.util.Locale.ROOT, "%019d", sequence)
            + "_" + record.uuid()
            + "_v" + record.expectedVersion()
            + "_ft" + record.fencingToken()
            + "_recovered_" + UUID.randomUUID()
            + FILE_SUFFIX;
        return pendingDir.resolve(fileName);
    }

    private void scanExistingFiles() throws IOException {
        long pending = 0;
        long bytes = 0;
        try (var stream = Files.list(pendingDir)) {
            for (Path file : stream.filter(this::isSpoolFile).toList()) {
                pending++;
                bytes += safeSize(file);
            }
        }
        long failed;
        try (var stream = Files.list(failedDir)) {
            failed = stream.filter(this::isSpoolFile).count();
        }
        pendingCount.set(pending);
        totalBytes.set(bytes);
        failedCount.set(failed);
    }

    /** Append one record using a unique temporary file and an atomic rename. */
    public synchronized void append(EncodedFinalSave encoded) throws IOException {
        if (pendingCount.get() >= maxFiles) {
            throw new IOException("Final-save spool file limit reached: " + pendingCount.get()
                + "/" + maxFiles);
        }

        FinalSaveSpoolRecord record = new FinalSaveSpoolRecord(
            FinalSaveSpoolRecord.CURRENT_FORMAT,
            encoded.uuid(), encoded.clusterId(), encoded.serverName(), encoded.lockSessionId(),
            encoded.expectedVersion(), encoded.fencingToken(), encoded.checksum(),
            encoded.compressedBlob(), encoded.saveKind(), encoded.createdAt(), 0, null);

        long sequence = fileSequence.incrementAndGet();
        String fileName = FILE_TS.format(Instant.ofEpochMilli(encoded.createdAt()))
            + "_" + String.format(java.util.Locale.ROOT, "%019d", sequence)
            + "_" + encoded.uuid()
            + "_v" + encoded.expectedVersion()
            + "_ft" + encoded.fencingToken()
            + "_" + UUID.randomUUID()
            + FILE_SUFFIX;
        Path dst = pendingDir.resolve(fileName);
        Path tmp = pendingDir.resolve(fileName + "." + UUID.randomUUID() + ".tmp");

        boolean moved = false;
        try {
            writeRecord(tmp, record);
            long newSize = Files.size(tmp);
            if (newSize > maxBytes - totalBytes.get()) {
                throw new IOException("Final-save spool byte limit reached: " + totalBytes.get()
                    + " + " + newSize + " > " + maxBytes);
            }
            commitPendingAtomically(tmp, dst);
            moved = true;
            pendingCount.incrementAndGet();
            totalBytes.addAndGet(newSize);
            fsyncDirectory(pendingDir);
        } finally {
            if (!moved) {
                try { Files.deleteIfExists(tmp); } catch (IOException cleanupError) {
                    logger.log(Level.WARNING, "[FinalSaveSpool] Failed to delete incomplete temp spool file: " + tmp, cleanupError);
                }
            }
        }
    }

    private void writeRecord(Path path, FinalSaveSpoolRecord record) throws IOException {
        try (FileOutputStream fos = new FileOutputStream(path.toFile());
             BufferedOutputStream bos = new BufferedOutputStream(fos);
             DataOutputStream out = new DataOutputStream(bos)) {
            out.writeUTF(MAGIC);
            out.writeInt(FinalSaveSpoolRecord.CURRENT_FORMAT);
            out.writeUTF(record.uuid().toString());
            out.writeUTF(nonNull(record.clusterId()));
            out.writeUTF(nonNull(record.serverName()));
            out.writeUTF(nonNull(record.lockSessionId()));
            out.writeLong(record.expectedVersion());
            out.writeLong(record.fencingToken());
            out.writeLong(record.checksum());
            out.writeUTF(nonNull(record.saveKind()));
            out.writeLong(record.createdAt());
            out.writeInt(record.attempts());
            out.writeUTF(truncateUtf(record.lastError(), 8_192));
            byte[] blob = record.compressedBlob();
            out.writeInt(blob.length);
            out.write(blob);
            out.flush();
            if (fsync) {
                fos.getFD().sync();
            }
        }
    }

    private static String nonNull(String value) {
        return value != null ? value : "";
    }

    private static String truncateUtf(String value, int maxChars) {
        if (value == null) return "";
        return value.length() <= maxChars ? value : value.substring(0, maxChars);
    }

    /**
     * Probe that the pending directory supports atomic move (rename).
     * This is critical: non-atomic fallback (copy+delete) can leave half-written
     * .fspool files on crash, corrupting the final-save WAL.
     * Throws IOException if atomic move is not supported — refuses to start.
     */
    private void validateAtomicMoveSupport() throws IOException {
        UUID probeId = UUID.randomUUID();
        Path probeSrc = pendingDir.resolve(".atomic_probe." + probeId + ".tmp");
        Path probeDst = pendingDir.resolve(".atomic_probe." + probeId + ".fspool");
        try {
            Files.writeString(probeSrc, ATOMIC_PROBE_CONTENT,
                java.nio.charset.StandardCharsets.UTF_8,
                java.nio.file.StandardOpenOption.CREATE_NEW,
                java.nio.file.StandardOpenOption.WRITE);
            Files.writeString(probeDst, ATOMIC_PROBE_OLD_CONTENT,
                java.nio.charset.StandardCharsets.UTF_8,
                java.nio.file.StandardOpenOption.CREATE_NEW,
                java.nio.file.StandardOpenOption.WRITE);
            Files.move(probeSrc, probeDst,
                StandardCopyOption.ATOMIC_MOVE,
                StandardCopyOption.REPLACE_EXISTING);
            if (!Files.exists(probeDst)
                    || !ATOMIC_PROBE_CONTENT.equals(Files.readString(
                        probeDst, java.nio.charset.StandardCharsets.UTF_8))) {
                throw new IOException("Atomic replacement probe did not replace its destination: "
                    + probeDst);
            }
        } catch (AtomicMoveNotSupportedException e) {
            throw new IOException(
                "Final-save spool pending directory does not support atomic replacement: "
                    + pendingDir
                    + " - refusing to start. Use a local POSIX filesystem such as ext4/xfs, "
                    + "not NFS/CIFS/FUSE/network mounts.",
                e);
        } catch (IOException e) {
            throw new IOException(
                "Final-save spool pending directory failed its atomic replacement probe: "
                    + pendingDir + ". Refusing to start because retry WAL rewrites would be unsafe.",
                e);
        } finally {
            try { Files.deleteIfExists(probeSrc); } catch (IOException ignored) {}
            try { Files.deleteIfExists(probeDst); } catch (IOException ignored) {}
        }
    }

    /**
     * Commit a pending record atomically. NEVER falls back to non-atomic move —
     * a half-written .fspool file would corrupt the final-save WAL and potentially
     * lose player final state.
     */
    private static void commitPendingAtomically(Path source, Path target) throws IOException {
        try {
            Files.move(source, target, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            throw new IOException(
                "Final-save spool cannot commit pending record atomically: "
                    + source + " -> " + target
                    + ". Non-atomic fallback is forbidden because it may lose player final state.",
                e);
        }
    }

    /** Atomically replace an existing pending record with a completed retry rewrite. */
    private static void replacePendingAtomically(Path source, Path target) throws IOException {
        try {
            Files.move(source, target,
                StandardCopyOption.ATOMIC_MOVE,
                StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            throw new IOException(
                "Final-save spool cannot recover retry record atomically: "
                    + source + " -> " + target,
                e);
        }
    }

    /**
     * Archive a file (done/failed) with best-effort atomic move. Falls back to
     * non-atomic if the filesystem doesn't support it — these are already-applied
     * or permanently-rejected records, not pending WAL commits.
     */
    private static void archiveBestEffort(Path source, Path target) throws IOException {
        try {
            Files.move(source, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    /**
     * Fsync the directory to ensure the atomic rename itself is durable.
     * A requested fsync is part of the WAL contract, so unsupported directory
     * syncing fails closed instead of reporting a potentially unsafe success.
     */
    private void fsyncDirectory(Path dir) throws IOException {
        if (!fsync) return;
        try (var channel = java.nio.channels.FileChannel.open(
                dir, java.nio.file.StandardOpenOption.READ)) {
            channel.force(true);
        } catch (IOException | UnsupportedOperationException e) {
            if (requireDirectoryFsync) {
                throw new IOException("Directory fsync failed for final-save WAL: " + dir
                    + ". Refusing to claim durable WAL support on this filesystem.", e);
            }
            logger.log(Level.WARNING,
                "[FinalSaveSpool] Directory fsync is unsupported for " + dir
                    + ". File contents are synced, but rename durability depends on the filesystem.",
                e);
        }
    }

    /** Move a successfully replayed record out of pending storage. */
    public synchronized void moveToDone(Path file) {
        long size = safeSize(file);
        try {
            archiveBestEffort(file, doneDir.resolve(file.getFileName()));
            decrementPending(size);
            syncArchiveDirectories(doneDir, "archive applied WAL");
        } catch (IOException moveError) {
            logger.log(Level.WARNING, "[FinalSaveSpool] Failed to archive " + file
                + " in done/; deleting the already-applied pending record", moveError);
            try {
                if (Files.deleteIfExists(file)) {
                    decrementPending(size);
                }
            } catch (IOException deleteError) {
                logger.log(Level.WARNING, "[FinalSaveSpool] Failed to remove applied record " + file,
                    deleteError);
            }
        }
    }

    /** Move a permanently rejected record to failed/ and write its reason. */
    public synchronized void moveToFailed(Path file, String reason) {
        long size = safeSize(file);
        Path target = failedDir.resolve(file.getFileName());
        try {
            archiveBestEffort(file, target);
            decrementPending(size);
            failedCount.incrementAndGet();
            lastError = reason;
            syncArchiveDirectories(failedDir, "archive rejected WAL");
        } catch (IOException e) {
            logger.log(Level.WARNING, "[FinalSaveSpool] Failed to move " + file + " to failed/", e);
            return;
        }

        try {
            Path reasonFile = failedDir.resolve(file.getFileName() + ".reason.txt");
            Files.writeString(reasonFile, "reason=" + nonNull(reason) + "\ntime=" + Instant.now() + "\n");
        } catch (IOException e) {
            logger.log(Level.WARNING, "[FinalSaveSpool] Failed to write reason for " + target, e);
        }
    }

    private void syncArchiveDirectories(Path targetDir, String operation) {
        try {
            // Persist the destination link before the source unlink. If power
            // fails between the two forces, recovery sees at least one copy.
            fsyncDirectory(targetDir);
            fsyncDirectory(pendingDir);
        } catch (IOException e) {
            lastError = operation + " directory fsync failed: " + e.getMessage();
            logger.log(Level.SEVERE,
                "[FinalSaveSpool] " + operation
                    + " completed, but its directory metadata could not be synced.", e);
        }
    }

    private void decrementPending(long size) {
        pendingCount.updateAndGet(value -> Math.max(0, value - 1));
        totalBytes.updateAndGet(value -> Math.max(0, value - size));
    }

    /** Return newest final states first; applying an older record first releases its lock. */
    // P1 (issue #66): synchronized to ensure consistency with concurrent
    // append/moveToDone/moveToFailed. Without sync, Files.list(pendingDir)
    // could miss files that were just atomically moved in by append — those
    // files would only be picked up on the next replay cycle, delaying lock
    // release by up to one replay interval (5s default).
    public synchronized List<Path> listPending(int maxBatch) {
        if (maxBatch <= 0) return List.of();
        List<Path> files = new ArrayList<>();
        try (var stream = Files.list(pendingDir)) {
            stream.filter(this::isSpoolFile).forEach(files::add);
        } catch (IOException e) {
            logger.log(Level.WARNING, "[FinalSaveSpool] Failed to list pending files", e);
            return List.of();
        }

        files.sort(Comparator
            .comparingLong(this::safeCreatedAt).reversed()
            .thenComparing(Comparator.comparingLong(this::safeLastModified).reversed())
            .thenComparing((Path path) -> path.getFileName().toString(), Comparator.reverseOrder()));
        return files.size() <= maxBatch
            ? files
            : new ArrayList<>(files.subList(0, maxBatch));
    }

    /** Read and validate a current-generation spool record. */
    public FinalSaveSpoolRecord read(Path file) throws IOException {
        try (var fis = Files.newInputStream(file);
             var bis = new java.io.BufferedInputStream(fis);
             var dis = new DataInputStream(bis)) {
            String magic = dis.readUTF();
            if (!MAGIC.equals(magic)) {
                throw new IOException("Invalid magic: " + magic);
            }
            int formatVersion = dis.readInt();
            if (formatVersion != FinalSaveSpoolRecord.CURRENT_FORMAT) {
                throw new IOException("Unsupported spool format " + formatVersion
                    + " (required " + FinalSaveSpoolRecord.CURRENT_FORMAT
                    + "); legacy player payloads are not replayable");
            }

            UUID uuid;
            try {
                uuid = UUID.fromString(dis.readUTF());
            } catch (IllegalArgumentException e) {
                throw new IOException("Invalid player UUID in spool record", e);
            }
            String clusterId = dis.readUTF();
            String serverName = dis.readUTF();
            String lockSessionId = dis.readUTF();
            long expectedVersion = dis.readLong();
            long fencingToken = dis.readLong();
            long checksum = dis.readLong();
            String saveKind = dis.readUTF();
            long createdAt = dis.readLong();
            int attempts = dis.readInt();
            if (attempts < 0) {
                throw new IOException("Invalid negative replay attempt count: " + attempts);
            }
            String encodedError = dis.readUTF();
            String lastRecordError = encodedError.isEmpty() ? null : encodedError;

            int blobLen = dis.readInt();
            int maxBlobBytes = CompressionUtil.getMaxWrappedBytes();
            if (blobLen <= 0 || blobLen > maxBlobBytes) {
                throw new IOException("Invalid spool blob length: " + blobLen
                    + " (limit=" + maxBlobBytes + ")");
            }
            byte[] blob = new byte[blobLen];
            dis.readFully(blob);
            if (dis.read() != -1) {
                throw new IOException("Trailing bytes after spool record payload");
            }
            return new FinalSaveSpoolRecord(
                formatVersion, uuid, clusterId, serverName,
                lockSessionId.isEmpty() ? null : lockSessionId,
                expectedVersion, fencingToken, checksum, blob,
                saveKind, createdAt, attempts, lastRecordError);
        }
    }

    /** Atomically rewrite a record for a same-session CAS retry. */
    public synchronized void rewriteWithUpdatedVersion(Path file, long newExpectedVersion,
                                                        String error) throws IOException {
        FinalSaveSpoolRecord current = read(file);
        FinalSaveSpoolRecord updated = new FinalSaveSpoolRecord(
            FinalSaveSpoolRecord.CURRENT_FORMAT,
            current.uuid(), current.clusterId(), current.serverName(), current.lockSessionId(),
            newExpectedVersion, current.fencingToken(), current.checksum(), current.compressedBlob(),
            current.saveKind(), current.createdAt(), current.attempts() + 1, error);

        Path tmp = file.resolveSibling(file.getFileName() + "." + UUID.randomUUID() + ".rewrite.tmp");
        long oldSize = safeSize(file);
        boolean moved = false;
        try {
            writeRecord(tmp, updated);
            long newSize = Files.size(tmp);
            long projectedBytes = totalBytes.get() - oldSize + newSize;
            if (projectedBytes > maxBytes) {
                throw new IOException("Final-save spool byte limit would be exceeded by rewrite: "
                    + projectedBytes + " > " + maxBytes);
            }
            replacePendingAtomically(tmp, file);
            moved = true;
            totalBytes.updateAndGet(value -> Math.max(0, value - oldSize + newSize));
            fsyncDirectory(pendingDir);
        } finally {
            if (!moved) {
                try {
                    Files.deleteIfExists(tmp);
                } catch (IOException cleanupError) {
                    logger.log(Level.WARNING,
                        "[FinalSaveSpool] Failed to delete incomplete rewrite: " + tmp,
                        cleanupError);
                }
            }
        }
    }

    public void rewriteWithUpdatedVersion(Path file, long newExpectedVersion) throws IOException {
        rewriteWithUpdatedVersion(file, newExpectedVersion, "same-session version conflict");
    }

    /** Remove failed records older than the configured retention period. */
    public synchronized void cleanupExpiredFailed() {
        if (retainFailedDays == 0) return;
        Instant cutoff = Instant.now().minus(retainFailedDays, ChronoUnit.DAYS);
        try (var stream = Files.list(failedDir)) {
            for (Path file : stream.filter(this::isSpoolFile).toList()) {
                try {
                    if (Files.getLastModifiedTime(file).toInstant().isAfter(cutoff)) continue;
                    if (Files.deleteIfExists(file)) {
                        failedCount.updateAndGet(value -> Math.max(0, value - 1));
                    }
                    Files.deleteIfExists(failedDir.resolve(file.getFileName() + ".reason.txt"));
                } catch (IOException e) {
                    logger.log(Level.WARNING, "[FinalSaveSpool] Failed to expire " + file, e);
                }
            }
        } catch (IOException e) {
            logger.log(Level.WARNING, "[FinalSaveSpool] Failed to scan failed records", e);
        }
    }

    /**
     * Applied records are retained briefly for forensics, then removed so the
     * done directory cannot grow without bound and consume space needed by
     * authoritative pending WAL records.
     */
    public synchronized void cleanupExpiredDone() {
        Instant cutoff = Instant.now().minus(RETAIN_DONE_DAYS, ChronoUnit.DAYS);
        try (var stream = Files.list(doneDir)) {
            for (Path file : stream.filter(this::isSpoolFile).toList()) {
                try {
                    if (Files.getLastModifiedTime(file).toInstant().isAfter(cutoff)) continue;
                    Files.deleteIfExists(file);
                } catch (IOException e) {
                    logger.log(Level.WARNING,
                        "[FinalSaveSpool] Failed to expire applied WAL " + file, e);
                }
            }
        } catch (IOException e) {
            logger.log(Level.WARNING,
                "[FinalSaveSpool] Failed to scan applied WAL records", e);
        }
    }

    private boolean isSpoolFile(Path file) {
        return Files.isRegularFile(file) && file.getFileName().toString().endsWith(FILE_SUFFIX);
    }

    private long safeSize(Path file) {
        try {
            return Files.size(file);
        } catch (IOException e) {
            return 0;
        }
    }

    private long safeLastModified(Path file) {
        try {
            return Files.getLastModifiedTime(file).toMillis();
        } catch (IOException e) {
            return Long.MAX_VALUE;
        }
    }

    private long safeCreatedAt(Path file) {
        String name = file.getFileName().toString();
        try {
            int separator = name.indexOf('_');
            if (separator > 0) {
                return Instant.from(FILE_TS.parse(name.substring(0, separator))).toEpochMilli();
            }
        } catch (RuntimeException ignored) {
            // Fall back to filesystem metadata for legacy or manually renamed files.
        }
        return safeLastModified(file);
    }

    /** Best-effort UUID extraction used to block older records after a corrupt read. */
    public Optional<UUID> tryExtractUuid(Path file) {
        String[] parts = file.getFileName().toString().split("_", 4);
        if (parts.length < 4) return Optional.empty();
        try {
            return Optional.of(UUID.fromString(parts[2]));
        } catch (IllegalArgumentException e) {
            return Optional.empty();
        }
    }

    public long getPendingCount() { return pendingCount.get(); }
    public long getFailedCount() { return failedCount.get(); }
    public long getTotalBytes() { return totalBytes.get(); }
    public long getLastReplayAt() { return lastReplayAt; }
    public String getLastError() { return lastError; }

    public void recordReplay() {
        lastReplayAt = System.currentTimeMillis();
    }

    public void recordReplayError(String error) {
        lastError = error;
        lastReplayAt = System.currentTimeMillis();
    }
}
