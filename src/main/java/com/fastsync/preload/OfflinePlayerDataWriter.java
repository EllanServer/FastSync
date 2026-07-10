package com.fastsync.preload;

import com.fastsync.config.ConfigManager;
import com.fastsync.data.PlayerData;
import com.fastsync.serialization.ItemStackCompat;
import net.momirealms.sparrow.nbt.CompoundTag;
import net.momirealms.sparrow.nbt.ListTag;
import net.momirealms.sparrow.nbt.NBT;
import net.momirealms.sparrow.nbt.Tag;
import org.bukkit.Bukkit;
import org.bukkit.GameMode;
import org.bukkit.inventory.ItemStack;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.BooleanSupplier;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

/**
 * Installs vanilla-owned fields into the target world's playerdata file before
 * the server starts loading the player. Database data remains authoritative;
 * this file is only a pre-login acceleration layer.
 */
public final class OfflinePlayerDataWriter {

    private static final int BULK_ITEM_FORMAT = 1;
    private static final int MAX_ITEM_SLOTS = 256;
    private static final long MAX_PLAYERDATA_FILE_BYTES = 16L * 1024 * 1024;
    private static final long MAX_PLAYERDATA_RAW_BYTES = 64L * 1024 * 1024;

    private final Logger logger;
    private final Path playerDataDirectory;
    private final int currentDataVersion;
    private final ConcurrentHashMap<UUID, ReentrantLock> fileLocks = new ConcurrentHashMap<>();

    public OfflinePlayerDataWriter(Logger logger, Path playerDataDirectory, int currentDataVersion) {
        this.logger = Objects.requireNonNull(logger, "logger");
        this.playerDataDirectory = Objects.requireNonNull(playerDataDirectory, "playerDataDirectory")
            .toAbsolutePath().normalize();
        this.currentDataVersion = currentDataVersion;
    }

    public static OfflinePlayerDataWriter forPrimaryWorld(Logger logger) {
        if (Bukkit.getWorlds().isEmpty()) {
            throw new IllegalStateException("No Bukkit world is available for offline playerdata preload");
        }
        Path directory = Bukkit.getWorlds().getFirst().getWorldFolder().toPath().resolve("playerdata");
        return new OfflinePlayerDataWriter(logger, directory, Bukkit.getUnsafe().getDataVersion());
    }

    public WriteResult write(UUID uuid, UUID transferId, PlayerData data,
                             ConfigManager config, BooleanSupplier loginStarted) {
        Objects.requireNonNull(uuid, "uuid");
        Objects.requireNonNull(transferId, "transferId");
        Objects.requireNonNull(data, "data");
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(loginStarted, "loginStarted");

        ReentrantLock lock = fileLocks.computeIfAbsent(uuid, ignored -> new ReentrantLock());
        lock.lock();
        try {
            if (loginStarted.getAsBoolean()) {
                return WriteResult.cancelled("player login already started");
            }
            Files.createDirectories(playerDataDirectory);
            Path destination = playerDataDirectory.resolve(uuid + ".dat");
            Path temporary = playerDataDirectory.resolve(uuid + ".dat.fastsync-" + transferId + ".tmp");
            Path oldTemporary = playerDataDirectory.resolve(uuid + ".dat_old.fastsync-" + transferId + ".tmp");
            Path oldDestination = playerDataDirectory.resolve(uuid + ".dat_old");
            requireInsideDirectory(destination);
            requireInsideDirectory(temporary);

            CompoundTag root = readExisting(destination);
            long mask = mergeVanillaFields(root, data, config);
            root.putInt("DataVersion", currentDataVersion);
            if (!root.containsKey("UUID")) {
                root.putUUID("UUID", uuid);
            }

            try {
                writeCompressedAndSync(temporary, root);
                if (loginStarted.getAsBoolean()) {
                    Files.deleteIfExists(temporary);
                    return WriteResult.cancelled("player login started during offline write");
                }

                if (Files.isRegularFile(destination, LinkOption.NOFOLLOW_LINKS)) {
                    Files.copy(destination, oldTemporary, StandardCopyOption.REPLACE_EXISTING);
                    forceFile(oldTemporary);
                    atomicReplace(oldTemporary, oldDestination);
                }
                atomicReplace(temporary, destination);
                forceDirectory(playerDataDirectory);
                return WriteResult.success(mask);
            } finally {
                Files.deleteIfExists(temporary);
                Files.deleteIfExists(oldTemporary);
            }
        } catch (Exception e) {
            logger.log(Level.WARNING, "[Preload] Offline playerdata write failed for " + uuid, e);
            return WriteResult.failed(e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage());
        } finally {
            lock.unlock();
            if (!lock.hasQueuedThreads()) {
                fileLocks.remove(uuid, lock);
            }
        }
    }

    private CompoundTag readExisting(Path destination) throws IOException {
        if (!Files.exists(destination, LinkOption.NOFOLLOW_LINKS)) {
            return NBT.createCompound();
        }
        if (!Files.isRegularFile(destination, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("playerdata destination is not a regular file: " + destination);
        }
        long size = Files.size(destination);
        if (size <= 0 || size > MAX_PLAYERDATA_FILE_BYTES) {
            throw new IOException("invalid existing playerdata size: " + size);
        }
        try (InputStream file = Files.newInputStream(destination);
             InputStream bounded = new BoundedInputStream(file, MAX_PLAYERDATA_FILE_BYTES);
             GZIPInputStream gzip = new GZIPInputStream(bounded);
             DataInputStream in = new DataInputStream(new BoundedInputStream(gzip, MAX_PLAYERDATA_RAW_BYTES))) {
            // Vanilla NbtIo.writeCompressed writes a named root compound with
            // an empty UTF name (0A 00 00). Sparrow's boolean controls that
            // root-name field; it must be true for on-disk playerdata and for
            // Paper ItemStack.serializeAsBytes() payloads.
            CompoundTag root = NBT.readCompound(in, true);
            if (root == null) {
                throw new IOException("existing playerdata has no root compound");
            }
            return root;
        }
    }

    static long mergeVanillaFields(CompoundTag root, PlayerData data, ConfigManager config) throws IOException {
        long mask = 0;
        if (config.isSyncInventory() && data.getInventory() != null && data.getArmor() != null) {
            ListTag inventory = NBT.createList();
            appendItems(inventory, data.getInventory(), 0);
            appendItems(inventory, data.getArmor(), 100);
            if (!ItemStackCompat.isEmpty(data.getOffhand())) {
                CompoundTag offhand = decodeItem(data.getOffhand());
                offhand.putByte("Slot", (byte) -106);
                inventory.add(offhand);
            }
            root.put("Inventory", inventory);
            mask |= VanillaFieldMask.INVENTORY;
        }
        if (config.isSyncEnderChest() && data.getEnderChest() != null) {
            ListTag ender = NBT.createList();
            appendItems(ender, data.getEnderChest(), 0);
            root.put("EnderItems", ender);
            mask |= VanillaFieldMask.ENDER_CHEST;
        }
        if (config.isSyncHealth()) {
            root.putFloat("Health", (float) Math.max(0.0, data.getHealth()));
            // Max health lives in the version-sensitive attributes structure.
            // Keep the small Bukkit health apply so values above the target's
            // default max cannot be clamped before attributes are restored.
        }
        if (config.isSyncFood()) {
            root.putInt("foodLevel", data.getFoodLevel());
            root.putFloat("foodSaturationLevel", data.getSaturation());
            root.putFloat("foodExhaustionLevel", data.getExhaustion());
            mask |= VanillaFieldMask.FOOD;
        }
        if (config.isSyncExperience()) {
            root.putInt("XpLevel", data.getExpLevel());
            root.putFloat("XpP", data.getExpProgress());
            root.putInt("XpTotal", data.getTotalExperience());
            mask |= VanillaFieldMask.EXPERIENCE;
        }
        if (config.isSyncGameMode() && data.getGameMode() != null) {
            root.putInt("playerGameType", vanillaGameMode(data.getGameMode()));
            mask |= VanillaFieldMask.GAME_MODE;
        }
        if (config.isSyncFireTicks()) {
            root.putShort("Fire", saturatedShort(data.getFireTicks()));
            mask |= VanillaFieldMask.FIRE_TICKS;
        }
        if (config.isSyncAir()) {
            root.putShort("Air", saturatedShort(data.getRemainingAir()));
            mask |= VanillaFieldMask.AIR;
        }
        if (config.isSyncFlight()) {
            CompoundTag abilities = root.getCompound("abilities", NBT.createCompound());
            abilities.putBoolean("mayfly", data.isAllowFlight());
            abilities.putBoolean("flying", data.isFlying() && data.isAllowFlight());
            root.put("abilities", abilities);
            mask |= VanillaFieldMask.FLIGHT;
        }
        return mask;
    }

    private static void appendItems(ListTag destination, ItemStack[] items, int slotOffset) throws IOException {
        if (items.length > MAX_ITEM_SLOTS) {
            throw new IOException("item array exceeds " + MAX_ITEM_SLOTS + " slots");
        }
        byte[] bulk = ItemStackCompat.serializeItems(items);
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(bulk))) {
            int format = in.readUnsignedByte();
            if (format != BULK_ITEM_FORMAT) {
                throw new IOException("unsupported Paper bulk item format: " + format);
            }
            int count = in.readInt();
            if (count != items.length || count < 0 || count > MAX_ITEM_SLOTS) {
                throw new IOException("invalid Paper bulk item count: " + count);
            }
            for (int slot = 0; slot < count; slot++) {
                int length = in.readInt();
                if (length < 0 || length > com.fastsync.serialization.CompressionUtil.getMaxRawBytes()) {
                    throw new IOException("invalid serialized item length: " + length);
                }
                if (length == 0) {
                    continue;
                }
                byte[] encoded = in.readNBytes(length);
                if (encoded.length != length) {
                    throw new EOFException("truncated serialized item");
                }
                CompoundTag item = decodeCompressedItem(encoded);
                int nativeSlot = slot + slotOffset;
                if (nativeSlot < Byte.MIN_VALUE || nativeSlot > Byte.MAX_VALUE) {
                    throw new IOException("item slot cannot be represented by vanilla NBT: " + nativeSlot);
                }
                item.putByte("Slot", (byte) nativeSlot);
                destination.add(item);
            }
            if (in.read() != -1) {
                throw new IOException("trailing bytes in Paper bulk item payload");
            }
        }
    }

    private static CompoundTag decodeItem(ItemStack item) throws IOException {
        return decodeCompressedItem(ItemStackCompat.serialize(item));
    }

    static CompoundTag decodeCompressedItem(byte[] encoded) throws IOException {
        try (GZIPInputStream gzip = new GZIPInputStream(new ByteArrayInputStream(encoded));
             DataInputStream in = new DataInputStream(
                 new BoundedInputStream(gzip, com.fastsync.serialization.CompressionUtil.getMaxRawBytes()))) {
            CompoundTag item = NBT.readCompound(in, true);
            if (item == null || item.getString("id", "").isBlank()) {
                throw new IOException("Paper item payload has no item id");
            }
            if (in.read() != -1) {
                throw new IOException("Paper item payload has trailing NBT bytes");
            }
            item.remove("DataVersion");
            return item;
        }
    }

    private void writeCompressedAndSync(Path target, CompoundTag root) throws IOException {
        try (OutputStream file = Files.newOutputStream(target,
                 StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
             GZIPOutputStream gzip = new GZIPOutputStream(file);
             DataOutputStream out = new DataOutputStream(gzip)) {
            NBT.writeCompound(root, out, true);
            out.flush();
            gzip.finish();
        }
        forceFile(target);
    }

    private static void forceFile(Path path) throws IOException {
        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.WRITE)) {
            channel.force(true);
        }
    }

    private static void forceDirectory(Path directory) {
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        } catch (IOException | UnsupportedOperationException ignored) {
            // Some filesystems (notably Windows) do not expose directory fsync.
        }
    }

    private static void atomicReplace(Path source, Path destination) throws IOException {
        try {
            Files.move(source, destination,
                StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            throw new IOException("filesystem does not support atomic playerdata replacement", e);
        }
    }

    private void requireInsideDirectory(Path path) throws IOException {
        Path normalized = path.toAbsolutePath().normalize();
        if (!normalized.getParent().equals(playerDataDirectory)) {
            throw new IOException("playerdata path escaped configured directory");
        }
    }

    private static int vanillaGameMode(GameMode mode) {
        return switch (mode) {
            case SURVIVAL -> 0;
            case CREATIVE -> 1;
            case ADVENTURE -> 2;
            case SPECTATOR -> 3;
        };
    }

    private static short saturatedShort(int value) {
        return (short) Math.max(Short.MIN_VALUE, Math.min(Short.MAX_VALUE, value));
    }

    public record WriteResult(Status status, long vanillaFieldMask, String detail) {
        public enum Status { SUCCESS, CANCELLED, FAILED }
        public static WriteResult success(long mask) { return new WriteResult(Status.SUCCESS, mask, ""); }
        public static WriteResult cancelled(String detail) { return new WriteResult(Status.CANCELLED, 0, detail); }
        public static WriteResult failed(String detail) { return new WriteResult(Status.FAILED, 0, detail); }
        public boolean success() { return status == Status.SUCCESS; }
    }

    private static final class BoundedInputStream extends InputStream {
        private final InputStream delegate;
        private long remaining;

        private BoundedInputStream(InputStream delegate, long maximumBytes) {
            this.delegate = delegate;
            this.remaining = maximumBytes;
        }

        @Override
        public int read() throws IOException {
            if (remaining <= 0) throw new IOException("NBT input exceeds configured safety bound");
            int value = delegate.read();
            if (value >= 0) remaining--;
            return value;
        }

        @Override
        public int read(byte[] bytes, int offset, int length) throws IOException {
            if (remaining <= 0) throw new IOException("NBT input exceeds configured safety bound");
            int allowed = (int) Math.min(length, remaining);
            int read = delegate.read(bytes, offset, allowed);
            if (read > 0) remaining -= read;
            return read;
        }

        @Override
        public void close() throws IOException {
            delegate.close();
        }
    }
}
