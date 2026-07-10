package com.fastsync.serialization;

import com.fastsync.data.PlayerData;
import net.momirealms.sparrow.nbt.ByteArrayTag;
import net.momirealms.sparrow.nbt.CompoundTag;
import net.momirealms.sparrow.nbt.NBT;
import org.bukkit.Material;
import org.bukkit.inventory.ItemStack;
import org.junit.jupiter.api.Test;
import org.mockito.MockedStatic;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class PlayerDataSerializerBulkItemTest {

    @Test
    void fullPayloadUsesOneBulkByteArrayPerFixedSlotGroup() throws Exception {
        ItemStack[] inventory = {mock(ItemStack.class), null};
        ItemStack[] armor = {mock(ItemStack.class)};
        ItemStack[] enderChest = {null, mock(ItemStack.class)};
        byte[] inventoryBytes = {1, 2, 3};
        byte[] armorBytes = {4, 5};
        byte[] enderBytes = {6, 7, 8, 9};

        PlayerData data = new PlayerData();
        data.setInventory(inventory);
        data.setArmor(armor);
        data.setEnderChest(enderChest);

        try (MockedStatic<ItemStack> paperItems = mockStatic(ItemStack.class)) {
            paperItems.when(() -> ItemStack.serializeItemsAsBytes(inventory))
                .thenReturn(inventoryBytes);
            paperItems.when(() -> ItemStack.serializeItemsAsBytes(armor))
                .thenReturn(armorBytes);
            paperItems.when(() -> ItemStack.serializeItemsAsBytes(enderChest))
                .thenReturn(enderBytes);

            CompoundTag root = NBT.fromBytes(PlayerDataSerializer.serialize(data));

            assertEquals(3, root.getInt("_format"));
            assertInstanceOf(ByteArrayTag.class, root.get("inventory"));
            assertInstanceOf(ByteArrayTag.class, root.get("armor"));
            assertInstanceOf(ByteArrayTag.class, root.get("enderChest"));
            assertArrayEquals(inventoryBytes, root.getByteArray("inventory"));
            assertArrayEquals(armorBytes, root.getByteArray("armor"));
            assertArrayEquals(enderBytes, root.getByteArray("enderChest"));
            assertNull(root.get("potionEffectsPresent"));
            assertNotNull(root.get("potionEffectsState"));

            paperItems.verify(() -> ItemStack.serializeItemsAsBytes(inventory), times(1));
            paperItems.verify(() -> ItemStack.serializeItemsAsBytes(armor), times(1));
            paperItems.verify(() -> ItemStack.serializeItemsAsBytes(enderChest), times(1));
        }
    }

    @Test
    void inventoryComponentUsesBulkPayloadAndMandatoryStateMarker() throws Exception {
        ItemStack[] inventory = {mock(ItemStack.class)};
        byte[] inventoryBytes = {11, 12, 13};
        PlayerData data = new PlayerData();
        data.setInventory(inventory);
        data.setOffhand(null);

        try (MockedStatic<ItemStack> paperItems = mockStatic(ItemStack.class)) {
            paperItems.when(() -> ItemStack.serializeItemsAsBytes(inventory))
                .thenReturn(inventoryBytes);

            CompoundTag root = NBT.fromBytes(
                PlayerDataSerializer.serializeComponent("INVENTORY", data));
            CompoundTag component = (CompoundTag) root.get("INVENTORY");

            assertEquals(3, root.getInt("_format"));
            assertInstanceOf(ByteArrayTag.class, component.get("inventory"));
            assertArrayEquals(inventoryBytes, component.getByteArray("inventory"));
            assertEquals(0, component.getByte("offhandState"));
            assertNull(component.get("offhandPresent"));
            assertNull(component.get("_present"));
        }
    }

    @Test
    void bulkDeserializerPreservesLengthAndNormalizesAirSlots() {
        byte[] payload = {42};
        ItemStack stone = mock(ItemStack.class);
        when(stone.getType()).thenReturn(Material.STONE);
        ItemStack air = mock(ItemStack.class);
        when(air.getType()).thenReturn(Material.AIR);

        try (MockedStatic<ItemStack> paperItems = mockStatic(ItemStack.class)) {
            paperItems.when(() -> ItemStack.deserializeItemsFromBytes(payload))
                .thenReturn(new ItemStack[]{stone, air, null});

            ItemStack[] decoded = ItemStackCompat.deserializeItems(payload);

            assertEquals(3, decoded.length);
            assertSame(stone, decoded[0]);
            assertNull(decoded[1]);
            assertNull(decoded[2]);
        }
    }

    @Test
    void emptyBulkPayloadFailsClosedBeforePaperDecode() {
        assertThrows(ItemSerializationException.class,
            () -> ItemStackCompat.deserializeItems(new byte[0]));
    }

    @Test
    void oversizedBulkPayloadFailsBeforeOuterNbtAllocation() {
        ItemStack[] inventory = {mock(ItemStack.class)};
        int previousRawLimit = CompressionUtil.getMaxRawBytes();
        int previousWrappedLimit = CompressionUtil.getMaxWrappedBytes();
        CompressionUtil.configureLimits(8, 64);
        try (MockedStatic<ItemStack> paperItems = mockStatic(ItemStack.class)) {
            paperItems.when(() -> ItemStack.serializeItemsAsBytes(inventory))
                .thenReturn(new byte[9]);

            ItemSerializationException error = assertThrows(ItemSerializationException.class,
                () -> ItemStackCompat.serializeItems(inventory));

            assertTrue(error.getMessage().contains("serialization.max-raw-bytes"));
        } finally {
            CompressionUtil.configureLimits(previousRawLimit, previousWrappedLimit);
        }
    }
}
