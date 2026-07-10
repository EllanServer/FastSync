package com.fastsync.serialization;

import com.fastsync.data.PlayerData;
import com.fastsync.database.DatabaseManager;
import com.fastsync.sync.dirty.SyncField;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PlayerDataSerializerFieldTest {

    @Test
    void splitFieldsProduceIndependentFingerprints() throws IOException {
        PlayerData before = new PlayerData();
        before.setHealth(10.0);
        before.setMaxHealth(20.0);
        PlayerData after = new PlayerData();
        after.setHealth(11.0);
        after.setMaxHealth(20.0);

        byte[] beforeHealth = DatabaseManager.computeFingerprint(
            PlayerDataSerializer.serializeField(SyncField.HEALTH, before));
        byte[] afterHealth = DatabaseManager.computeFingerprint(
            PlayerDataSerializer.serializeField(SyncField.HEALTH, after));
        byte[] beforeMaximum = DatabaseManager.computeFingerprint(
            PlayerDataSerializer.serializeField(SyncField.MAX_HEALTH, before));
        byte[] afterMaximum = DatabaseManager.computeFingerprint(
            PlayerDataSerializer.serializeField(SyncField.MAX_HEALTH, after));

        assertNotEquals(java.util.HexFormat.of().formatHex(beforeHealth),
            java.util.HexFormat.of().formatHex(afterHealth));
        assertArrayEquals(beforeMaximum, afterMaximum,
            "changing health must not dirty the max-health field fingerprint");
    }

    @Test
    void mapInsertionOrderDoesNotChangeFingerprint() throws IOException {
        PlayerData first = new PlayerData();
        Map<String, byte[]> firstPdc = new LinkedHashMap<>();
        firstPdc.put("example:z", new byte[]{3});
        firstPdc.put("example:a", new byte[]{1, 2});
        first.setPersistentDataContainer(firstPdc);

        PlayerData second = new PlayerData();
        Map<String, byte[]> secondPdc = new LinkedHashMap<>();
        secondPdc.put("example:a", new byte[]{1, 2});
        secondPdc.put("example:z", new byte[]{3});
        second.setPersistentDataContainer(secondPdc);

        assertArrayEquals(
            PlayerDataSerializer.serializeField(SyncField.PDC, first),
            PlayerDataSerializer.serializeField(SyncField.PDC, second));
    }

    @Test
    void emptyCollectionFieldsExplicitlyClearBaseline() throws IOException {
        PlayerData empty = new PlayerData();
        empty.setPotionEffects(List.of());
        empty.setPersistentDataContainer(Map.of());

        PlayerData target = new PlayerData();
        target.setPotionEffects(List.of(new PlayerData.PotionEffectData(
            "minecraft:speed", 100, 1, false, true, true)));
        target.setPersistentDataContainer(Map.of("example:old", new byte[]{9}));

        PlayerDataSerializer.deserializeField(SyncField.POTION_EFFECTS,
            PlayerDataSerializer.serializeField(SyncField.POTION_EFFECTS, empty), target);
        PlayerDataSerializer.deserializeField(SyncField.PDC,
            PlayerDataSerializer.serializeField(SyncField.PDC, empty), target);

        assertTrue(target.getPotionEffects().isEmpty());
        assertTrue(target.getPersistentDataContainer().isEmpty());
    }

    @Test
    void scalarFieldsRoundTripWithoutTouchingSiblings() throws IOException {
        PlayerData source = new PlayerData();
        source.setFoodLevel(7);
        source.setSaturation(1.25F);
        source.setExhaustion(0.75F);

        PlayerData target = new PlayerData();
        target.setFoodLevel(20);
        target.setSaturation(5.0F);
        target.setExhaustion(0.0F);

        PlayerDataSerializer.deserializeField(SyncField.SATURATION,
            PlayerDataSerializer.serializeField(SyncField.SATURATION, source), target);

        assertEquals(20, target.getFoodLevel());
        assertEquals(1.25F, target.getSaturation());
        assertEquals(0.0F, target.getExhaustion());
    }

    @Test
    void wrongScalarTagTypeFailsClosed() {
        net.momirealms.sparrow.nbt.CompoundTag root =
            net.momirealms.sparrow.nbt.NBT.createCompound();
        root.putInt("_format", 3);
        net.momirealms.sparrow.nbt.CompoundTag field =
            net.momirealms.sparrow.nbt.NBT.createCompound();
        field.putString("value", "not-a-double");
        root.put(SyncField.HEALTH.name(), field);

        assertThrows(IOException.class, () -> PlayerDataSerializer.deserializeField(
            SyncField.HEALTH, net.momirealms.sparrow.nbt.NBT.toBytes(root), new PlayerData()));
    }
}
