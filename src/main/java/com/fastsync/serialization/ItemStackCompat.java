package com.fastsync.serialization;

import org.bukkit.Material;
import org.bukkit.inventory.ItemStack;

import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * ItemStack serialization using Paper 1.21.11-26.2 native NBT byte[] API.
 *
 * <p>Uses {@code ItemStack.serializeAsBytes()} / {@code ItemStack.deserializeBytes()}
 * and the bulk {@code serializeItemsAsBytes()} / {@code deserializeItemsFromBytes()}
 * APIs directly — no reflection, no Bukkit object serialization fallback, no NMS detection.
 * Paper writes the Minecraft DataVersion into each raw item NBT payload and
 * applies its built-in data converter when reading it on a newer server.
 * Runtime range: Paper 1.21.11 through 26.2 (api-version stays 1.21 so the
 * same Java 21 bytecode JAR loads at both ends).
 *
 * <p><b>Failure handling:</b> serialization / deserialization failures do
 * <em>not</em> return an empty array or {@code null}. Doing so would silently
 * turn an unserializable item into an air slot — a slot that fails to save
 * would be loaded back as empty on the next server, silently deleting the
 * player's item. Instead these methods throw {@link ItemSerializationException}
 * so the caller can fail the whole save or record a conflict snapshot.
 *
 * <p>The only legitimate "empty" result is for an actual air / null item, which
 * is a real inventory state and must round-trip as a zero-length byte array.
 */
public class ItemStackCompat {

    private static final Logger logger = Logger.getLogger("FastSync");

    private ItemStackCompat() {}

    /**
     * Serialize an ItemStack to byte[].
     *
     * @param item the ItemStack to serialize ({@code null} or air returns an
     *             empty array — a real, round-trippable air-slot representation)
     * @return serialized byte[] (empty for air / null)
     * @throws ItemSerializationException if {@code serializeAsBytes()} throws.
     *         The exception is propagated instead of being swallowed so the
     *         caller can fail the save rather than silently storing an air slot.
     */
    public static byte[] serialize(ItemStack item) {
        if (isEmpty(item)) {
            return new byte[0];
        }
        try {
            return requireWithinRawLimit(item.serializeAsBytes(), "single ItemStack");
        } catch (ItemSerializationException e) {
            throw e;
        } catch (Exception e) {
            logger.log(Level.SEVERE, "[ItemStackCompat] serializeAsBytes failed for "
                + item.getType() + ": " + e.getMessage(), e);
            throw new ItemSerializationException(
                "Failed to serialize ItemStack (" + item.getType() + "): " + e.getMessage(), e);
        }
    }

    /**
     * Deserialize an ItemStack from byte[].
     *
     * @param bytes serialized bytes (empty / null returns {@code null} — an
     *              air slot; this is a real round-tripped state, not an error)
     * @return the deserialized ItemStack, or {@code null} for an empty payload
     * @throws ItemSerializationException if {@code deserializeBytes()} throws.
     *         Propagated so the caller can refuse to apply the corrupted
     *         component instead of silently dropping the item.
     */
    public static ItemStack deserialize(byte[] bytes) {
        if (bytes == null || bytes.length == 0) {
            return null;
        }
        try {
            return ItemStack.deserializeBytes(bytes);
        } catch (Exception e) {
            logger.log(Level.SEVERE, "[ItemStackCompat] deserializeBytes failed: " + e.getMessage(), e);
            throw new ItemSerializationException(
                "Failed to deserialize ItemStack: " + e.getMessage(), e);
        }
    }

    /**
     * Serialize an entire fixed-slot item array in one Paper NBT operation.
     * Paper preserves null slots as empty items, so array length and slot order
     * round-trip in one public container format. Paper still serializes each
     * non-empty item internally; this method removes FastSync's per-slot outer
     * NBT tags, not the individual item codec calls.
     */
    public static byte[] serializeItems(ItemStack[] items) {
        if (items == null) {
            throw new ItemSerializationException("Cannot serialize a null ItemStack array");
        }
        try {
            byte[] encoded = ItemStack.serializeItemsAsBytes(items);
            if (encoded == null || encoded.length == 0) {
                throw new IllegalStateException("Paper returned an empty bulk ItemStack payload");
            }
            return requireWithinRawLimit(encoded, items.length + " ItemStack slots");
        } catch (ItemSerializationException e) {
            throw e;
        } catch (Exception e) {
            logger.log(Level.SEVERE, "[ItemStackCompat] Bulk ItemStack serialization failed: "
                + e.getMessage(), e);
            throw new ItemSerializationException(
                "Failed to serialize " + items.length + " ItemStack slots: "
                    + e.getMessage(), e);
        }
    }

    /**
     * Deserialize a bulk Paper NBT item array and normalize empty Paper stacks
     * back to null slots, matching Bukkit inventory array conventions.
     */
    public static ItemStack[] deserializeItems(byte[] bytes) {
        if (bytes == null || bytes.length == 0) {
            throw new ItemSerializationException("Empty bulk ItemStack payload");
        }
        try {
            ItemStack[] items = ItemStack.deserializeItemsFromBytes(bytes);
            if (items == null) {
                throw new IllegalStateException("Paper returned a null ItemStack array");
            }
            for (int i = 0; i < items.length; i++) {
                ItemStack item = items[i];
                if (item != null && isAir(item.getType())) {
                    items[i] = null;
                }
            }
            return items;
        } catch (Exception e) {
            logger.log(Level.SEVERE, "[ItemStackCompat] Bulk ItemStack deserialization failed: "
                + e.getMessage(), e);
            throw new ItemSerializationException(
                "Failed to deserialize bulk ItemStack payload: " + e.getMessage(), e);
        }
    }

    private static boolean isAir(Material type) {
        return type == Material.AIR || type == Material.CAVE_AIR || type == Material.VOID_AIR;
    }

    private static byte[] requireWithinRawLimit(byte[] encoded, String context) {
        if (encoded == null) {
            throw new ItemSerializationException("Paper returned null for " + context);
        }
        int maxBytes = CompressionUtil.getMaxRawBytes();
        if (encoded.length > maxBytes) {
            throw new ItemSerializationException(context + " payload exceeds "
                + "serialization.max-raw-bytes: " + encoded.length + " > " + maxBytes);
        }
        return encoded;
    }

    public static boolean isEmpty(ItemStack item) {
        return item == null || isAir(item.getType());
    }
}
