package com.fastsync.serialization;

import com.fastsync.data.PlayerData;
import net.momirealms.sparrow.nbt.CompoundTag;
import net.momirealms.sparrow.nbt.NBT;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Clean-slate regression tests: pre-bulk payloads without the mandatory
 * format marker must be rejected instead of being partially interpreted.
 *
 * <p>These are pure serialization tests — no Paper runtime or DB required. The
 * crafted payloads skip every ItemStack branch (no {@code inventory}/{@code armor}
 * list tags), so they exercise only the presence-flag guards.
 */
class PlayerDataSerializerLegacyRejectionTest {

    /** A full payload without the bulk-format marker must be rejected. */
    @Test
    void deserializeRejectsPayloadMissingFormatMarker() throws IOException {
        CompoundTag root = NBT.createCompound();
        byte[] bytes = NBT.toBytes(root);

        IOException ex = assertThrows(IOException.class,
            () -> PlayerDataSerializer.deserialize(bytes),
            "Missing format marker must reject a legacy full payload");
        assertTrue(ex.getMessage().contains("_format"),
            "Exception should name the missing marker: " + ex.getMessage());
    }

    /** A component payload without the bulk-format marker must be rejected. */
    @Test
    void deserializeComponentRejectsMissingFormatMarker() throws IOException {
        CompoundTag root = NBT.createCompound();
        CompoundTag inventoryComponent = NBT.createCompound();
        root.put("INVENTORY", inventoryComponent);
        byte[] bytes = NBT.toBytes(root);

        IOException ex = assertThrows(IOException.class,
            () -> PlayerDataSerializer.deserializeComponent(
                "INVENTORY", bytes, new PlayerData()),
            "Missing format marker must reject a legacy component payload");
        assertTrue(ex.getMessage().contains("_format"),
            "Exception should name the missing marker: " + ex.getMessage());
    }
}
