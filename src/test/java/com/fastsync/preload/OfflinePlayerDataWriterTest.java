package com.fastsync.preload;

import com.fastsync.config.ConfigManager;
import com.fastsync.data.PlayerData;
import net.momirealms.sparrow.nbt.CompoundTag;
import net.momirealms.sparrow.nbt.NBT;
import org.bukkit.GameMode;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;
import java.util.logging.Logger;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class OfflinePlayerDataWriterTest {

    @TempDir
    Path temporaryDirectory;

    @Test
    void atomicallyWritesConfiguredVanillaFields() throws Exception {
        ConfigManager config = scalarConfig();
        PlayerData data = new PlayerData();
        data.setHealth(17.5);
        data.setFoodLevel(14);
        data.setSaturation(3.5f);
        data.setExhaustion(1.25f);
        data.setExpLevel(9);
        data.setExpProgress(0.4f);
        data.setTotalExperience(120);
        data.setGameMode(GameMode.ADVENTURE);
        data.setFireTicks(25);
        data.setRemainingAir(240);
        data.setAllowFlight(true);
        data.setFlying(true);

        UUID uuid = UUID.randomUUID();
        OfflinePlayerDataWriter writer = new OfflinePlayerDataWriter(
            Logger.getLogger("test"), temporaryDirectory, 5000);
        OfflinePlayerDataWriter.WriteResult result = writer.write(
            uuid, UUID.randomUUID(), data, config, () -> false);

        assertTrue(result.success());
        assertTrue(VanillaFieldMask.contains(result.vanillaFieldMask(), VanillaFieldMask.FOOD));
        assertTrue(VanillaFieldMask.contains(result.vanillaFieldMask(), VanillaFieldMask.EXPERIENCE));

        byte[] raw;
        try (GZIPInputStream gzip = new GZIPInputStream(
                 Files.newInputStream(temporaryDirectory.resolve(uuid + ".dat")))) {
            raw = gzip.readAllBytes();
        }
        assertEquals(10, Byte.toUnsignedInt(raw[0]));
        assertEquals(0, Byte.toUnsignedInt(raw[1]));
        assertEquals(0, Byte.toUnsignedInt(raw[2]));

        CompoundTag root;
        try (DataInputStream input = new DataInputStream(new ByteArrayInputStream(raw))) {
            root = NBT.readCompound(input, true);
        }
        assertEquals(5000, root.getInt("DataVersion"));
        assertEquals(17.5f, root.getFloat("Health"));
        assertEquals(14, root.getInt("foodLevel"));
        assertEquals(9, root.getInt("XpLevel"));
        assertEquals(2, root.getInt("playerGameType"));
        assertEquals(25, root.getShort("Fire"));
        assertEquals(240, root.getShort("Air"));
        assertTrue(root.getCompound("abilities").getBoolean("mayfly"));
        assertTrue(root.getCompound("abilities").getBoolean("flying"));
    }

    @Test
    void cancelsBeforeCreatingPlayerDataFile() {
        UUID uuid = UUID.randomUUID();
        OfflinePlayerDataWriter writer = new OfflinePlayerDataWriter(
            Logger.getLogger("test"), temporaryDirectory, 5000);

        OfflinePlayerDataWriter.WriteResult result = writer.write(
            uuid, UUID.randomUUID(), new PlayerData(), scalarConfig(), () -> true);

        assertEquals(OfflinePlayerDataWriter.WriteResult.Status.CANCELLED, result.status());
        assertFalse(Files.exists(temporaryDirectory.resolve(uuid + ".dat")));
    }

    @Test
    void unwrapsPaperCompressedItemNbtWithoutStringConversion() throws Exception {
        CompoundTag encodedItem = NBT.createCompound();
        encodedItem.putString("id", "minecraft:stone");
        encodedItem.putInt("count", 1);
        encodedItem.putInt("DataVersion", 5000);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (GZIPOutputStream gzip = new GZIPOutputStream(bytes);
             DataOutputStream output = new DataOutputStream(gzip)) {
            NBT.writeCompound(encodedItem, output, true);
        }

        CompoundTag decoded = OfflinePlayerDataWriter.decodeCompressedItem(bytes.toByteArray());

        assertEquals("minecraft:stone", decoded.getString("id"));
        assertFalse(decoded.containsKey("DataVersion"));
    }

    @Test
    void preservesUnownedTagsAndKeepsPreviousFileAsBackup() throws Exception {
        UUID uuid = UUID.randomUUID();
        Path destination = temporaryDirectory.resolve(uuid + ".dat");
        CompoundTag existing = NBT.createCompound();
        existing.putInt("DataVersion", 4900);
        existing.putFloat("Health", 4.0f);
        existing.putString("FastSyncTestPluginField", "keep-me");
        writeCompressed(destination, existing);

        PlayerData data = new PlayerData();
        data.setHealth(18.0);
        OfflinePlayerDataWriter writer = new OfflinePlayerDataWriter(
            Logger.getLogger("test"), temporaryDirectory, 5000);

        assertTrue(writer.write(
            uuid, UUID.randomUUID(), data, scalarConfig(), () -> false).success());

        CompoundTag installed = readCompressed(destination);
        CompoundTag backup = readCompressed(temporaryDirectory.resolve(uuid + ".dat_old"));
        assertEquals("keep-me", installed.getString("FastSyncTestPluginField"));
        assertEquals(18.0f, installed.getFloat("Health"));
        assertEquals("keep-me", backup.getString("FastSyncTestPluginField"));
        assertEquals(4.0f, backup.getFloat("Health"));
    }

    private static void writeCompressed(Path path, CompoundTag root) throws Exception {
        try (GZIPOutputStream gzip = new GZIPOutputStream(Files.newOutputStream(path));
             DataOutputStream output = new DataOutputStream(gzip)) {
            NBT.writeCompound(root, output, true);
        }
    }

    private static CompoundTag readCompressed(Path path) throws Exception {
        try (GZIPInputStream gzip = new GZIPInputStream(Files.newInputStream(path));
             DataInputStream input = new DataInputStream(gzip)) {
            return NBT.readCompound(input, true);
        }
    }

    private static ConfigManager scalarConfig() {
        ConfigManager config = mock(ConfigManager.class);
        when(config.isSyncInventory()).thenReturn(false);
        when(config.isSyncEnderChest()).thenReturn(false);
        when(config.isSyncHealth()).thenReturn(true);
        when(config.isSyncFood()).thenReturn(true);
        when(config.isSyncExperience()).thenReturn(true);
        when(config.isSyncGameMode()).thenReturn(true);
        when(config.isSyncFireTicks()).thenReturn(true);
        when(config.isSyncAir()).thenReturn(true);
        when(config.isSyncFlight()).thenReturn(true);
        return config;
    }
}
