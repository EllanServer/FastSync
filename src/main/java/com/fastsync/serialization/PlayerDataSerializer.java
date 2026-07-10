package com.fastsync.serialization;

import com.fastsync.data.PlayerData;
import com.fastsync.sync.dirty.SyncField;
import net.momirealms.sparrow.nbt.ByteArrayTag;
import net.momirealms.sparrow.nbt.ByteTag;
import net.momirealms.sparrow.nbt.CompoundTag;
import net.momirealms.sparrow.nbt.DoubleTag;
import net.momirealms.sparrow.nbt.FloatTag;
import net.momirealms.sparrow.nbt.IntTag;
import net.momirealms.sparrow.nbt.ListTag;
import net.momirealms.sparrow.nbt.LongTag;
import net.momirealms.sparrow.nbt.NBT;
import net.momirealms.sparrow.nbt.StringTag;
import net.momirealms.sparrow.nbt.Tag;
import org.bukkit.GameMode;
import org.bukkit.NamespacedKey;
import org.bukkit.Registry;
import org.bukkit.inventory.ItemStack;
import org.bukkit.potion.PotionEffect;
import org.bukkit.potion.PotionEffectType;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * Serializes PlayerData to/from raw byte[] using sparrow-nbt's CompoundTag.
 *
 * Replaces hand-written NbtBinaryReader/Writer with the professional sparrow-nbt library.
 * sparrow-nbt implements the exact NBT binary format specification:
 *   - Write: type tag byte → name (length-prefixed UTF-8) → payload per type spec
 *   - Read: read type byte → dispatch to correct read method → direct binary
 *
 * NBT.toBytes(CompoundTag) → binary byte[] (no string/base64/JSON)
 * NBT.fromBytes(byte[]) → CompoundTag (direct binary deserialization)
 *
 * The NBT binary format is fundamentally different from string/JSON:
 *   - Reader reads the type byte, then knows EXACTLY how many bytes to read next
 *   - Direct binary copy of primitive values - zero parsing overhead
 *   - No structural character parsing ([], {}, quotes, delimiters)
 */
public class PlayerDataSerializer {

    private static final String FORMAT_KEY = "_format";
    private static final int FORMAT_BULK_ITEM_ARRAYS = 3;

    private PlayerDataSerializer() {}

    /**
     * Serialize PlayerData to NBT binary byte[] using sparrow-nbt.
     */
    public static byte[] serialize(PlayerData data) throws IOException {
        CompoundTag root = NBT.createCompound();
        root.putInt(FORMAT_KEY, FORMAT_BULK_ITEM_ARRAYS);

        // Paper bulk NBT keeps slot order in one public container. Paper still
        // encodes non-empty items individually; FastSync avoids only its own
        // outer NBT tag allocation per slot.
        if (data.getInventory() != null) {
            root.putByteArray("inventory", ItemStackCompat.serializeItems(data.getInventory()));
        }
        if (data.getArmor() != null) {
            root.putByteArray("armor", ItemStackCompat.serializeItems(data.getArmor()));
        }
        if (!ItemStackCompat.isEmpty(data.getOffhand())) {
            root.putByteArray("offhand", ItemStackCompat.serialize(data.getOffhand()));
        }
        if (data.getEnderChest() != null) {
            root.putByteArray("enderChest", ItemStackCompat.serializeItems(data.getEnderChest()));
        }

        // Vitals
        root.putDouble("health", data.getHealth());
        root.putDouble("maxHealth", data.getMaxHealth());
        root.putInt("foodLevel", data.getFoodLevel());
        root.putFloat("saturation", data.getSaturation());
        root.putFloat("exhaustion", data.getExhaustion());

        // Experience
        root.putInt("expLevel", data.getExpLevel());
        root.putFloat("expProgress", data.getExpProgress());
        root.putInt("totalExperience", data.getTotalExperience());

        // Extra
        root.putString("gameMode", data.getGameMode() != null ? data.getGameMode().name() : "SURVIVAL");
        root.putInt("fireTicks", data.getFireTicks());
        root.putInt("remainingAir", data.getRemainingAir());
        root.putInt("maximumAir", data.getMaximumAir());

        // Flight status
        root.putBoolean("flying", data.isFlying());
        root.putBoolean("allowFlight", data.isAllowFlight());

        // Potion effects (list of compounds)
        // CRITICAL: write a presence flag AND always write the list tag, even
        // when the list is empty. The apply path distinguishes:
        //   null           = "not collected / unknown" → do not touch target
        //   empty list     = "explicitly no effects" → clear all target effects
        // If we only write the tag when non-empty (old behavior), a player who
        // cleared all effects on server A produces no tag in the Blob; server B
        // sees no tag, leaves data.potionEffects = null, and the apply path
        // (correctly) does NOT clear target effects — so the old effects
        // silently persist on server B.
        //
        // potionEffectsState=1 means meaningful (possibly empty); 0 means the
        // component was not collected. This marker is mandatory in format 3.
        if (data.getPotionEffects() != null) {
            root.putByte("potionEffectsState", (byte) 1);
            ListTag effectList = NBT.createList();
            for (PlayerData.PotionEffectData effect : data.getPotionEffects()) {
                CompoundTag effectTag = NBT.createCompound();
                effectTag.putString("type", effect.getTypeKey());
                effectTag.putInt("duration", effect.getDuration());
                effectTag.putInt("amplifier", effect.getAmplifier());
                byte effectFlags = 0;
                if (effect.isAmbient()) effectFlags |= 0x01;
                if (effect.isParticles()) effectFlags |= 0x02;
                if (effect.isIcon()) effectFlags |= 0x04;
                effectTag.putByte("flags", effectFlags);
                effectList.add(effectTag);
            }
            root.put("potionEffects", effectList);
        } else {
            root.putByte("potionEffectsState", (byte) 0);
        }

        // Advancements (compound of compounds: key -> {criterion -> timestamp})
        if (data.getAdvancements() != null && !data.getAdvancements().isEmpty()) {
            CompoundTag advancementsTag = NBT.createCompound();
            for (Map.Entry<String, Map<String, Long>> adv : data.getAdvancements().entrySet()) {
                CompoundTag criteriaTag = NBT.createCompound();
                for (Map.Entry<String, Long> criterion : adv.getValue().entrySet()) {
                    criteriaTag.putLong(criterion.getKey(), criterion.getValue());
                }
                advancementsTag.put(adv.getKey(), criteriaTag);
            }
            root.put("advancements", advancementsTag);
        }

        // Statistics (compound of compounds: category -> {statName -> value})
        if (data.getStatistics() != null && !data.getStatistics().isEmpty()) {
            CompoundTag statsTag = NBT.createCompound();
            for (Map.Entry<String, Map<String, Integer>> cat : data.getStatistics().entrySet()) {
                CompoundTag catTag = NBT.createCompound();
                for (Map.Entry<String, Integer> stat : cat.getValue().entrySet()) {
                    catTag.putInt(stat.getKey(), stat.getValue());
                }
                statsTag.put(cat.getKey(), catTag);
            }
            root.put("statistics", statsTag);
        }

        // Attributes (list of compounds)
        if (data.getAttributes() != null && !data.getAttributes().isEmpty()) {
            ListTag attrList = NBT.createList();
            for (PlayerData.AttributeData attr : data.getAttributes()) {
                CompoundTag attrTag = NBT.createCompound();
                attrTag.putString("key", attr.getAttributeKey());
                attrTag.putDouble("base", attr.getBaseValue());
                attrList.add(attrTag);
            }
            root.put("attributes", attrList);
        }

        // Persistent Data Container (compound of key -> byte[])
        if (data.getPersistentDataContainer() != null && !data.getPersistentDataContainer().isEmpty()) {
            CompoundTag pdcTag = NBT.createCompound();
            for (Map.Entry<String, byte[]> entry : data.getPersistentDataContainer().entrySet()) {
                pdcTag.putByteArray(entry.getKey(), entry.getValue());
            }
            root.put("pdc", pdcTag);
        }

        // Location (optional)
        if (data.getWorldName() != null) {
            root.putString("world", data.getWorldName());
            root.putString("worldUuid", data.getWorldUuid() != null ? data.getWorldUuid() : "");
            root.putDouble("x", data.getX());
            root.putDouble("y", data.getY());
            root.putDouble("z", data.getZ());
            root.putFloat("yaw", data.getYaw());
            root.putFloat("pitch", data.getPitch());
        }

        // Metadata
        root.putLong("version", data.getVersion());
        root.putLong("fencingToken", data.getFencingToken());
        root.putLong("timestamp", data.getTimestamp());
        root.putString("saveCause", data.getSaveCause() != null ? data.getSaveCause() : "disconnect");

        // Serialize CompoundTag to binary byte[] (native NBT binary format)
        return NBT.toBytes(root);
    }

    /**
     * Deserialize NBT binary byte[] to PlayerData using sparrow-nbt.
     *
     * NBT.fromBytes reads the type byte, then dispatches to the correct
     * read method - no string/JSON structural character parsing.
     */
    public static PlayerData deserialize(byte[] data) throws IOException {
        CompoundTag root = NBT.fromBytes(data);
        if (root == null) {
            throw new IOException("Invalid NBT root");
        }
        requireCurrentFormat(root, "full player payload");

        PlayerData playerData = new PlayerData();

        // Inventory + Armor + Offhand + Ender chest
        if (root.get("inventory") != null) {
            playerData.setInventory(readBulkItems(root, "inventory"));
        }
        if (root.get("armor") != null) {
            playerData.setArmor(readBulkItems(root, "armor"));
        }
        Tag offhandTag = root.get("offhand");
        if (offhandTag != null) {
            playerData.setOffhand(readSingleItem(root, "offhand"));
        }
        if (root.get("enderChest") != null) {
            playerData.setEnderChest(readBulkItems(root, "enderChest"));
        }

        // Vitals
        playerData.setHealth(root.getDouble("health"));
        playerData.setMaxHealth(root.getDouble("maxHealth"));
        playerData.setFoodLevel(root.getInt("foodLevel"));
        playerData.setSaturation(root.getFloat("saturation"));
        playerData.setExhaustion(root.getFloat("exhaustion"));

        // Experience
        playerData.setExpLevel(root.getInt("expLevel"));
        playerData.setExpProgress(root.getFloat("expProgress"));
        playerData.setTotalExperience(root.getInt("totalExperience"));

        // Extra
        // gameMode is stored as a STRING (e.g. "SURVIVAL", "CREATIVE"). The
        // legacy ordinal-byte format written by very old builds was removed
        // when the project dropped old-version compatibility; data still
        // carrying a byte tag here is treated as corrupt rather than silently
        // reinterpreted, so a future migration tool can find it.
        GameMode gameMode = GameMode.SURVIVAL;
        String gmName = root.getString("gameMode");
        if (gmName != null && !gmName.isEmpty()) {
            try {
                gameMode = GameMode.valueOf(gmName);
            } catch (IllegalArgumentException e) {
                throw new IOException("Unknown gameMode value '" + gmName
                    + "' (expected a GameMode name)", e);
            }
        }
        playerData.setGameMode(gameMode);
        playerData.setFireTicks(root.getInt("fireTicks"));
        playerData.setRemainingAir(root.getInt("remainingAir"));
        playerData.setMaximumAir(root.getInt("maximumAir"));

        // Flight status
        playerData.setFlying(root.getBoolean("flying"));
        playerData.setAllowFlight(root.getBoolean("allowFlight"));

        // Potion effects
        byte potionEffectsState = requireState(root, "potionEffectsState");
        if (potionEffectsState == 1) {
            List<PlayerData.PotionEffectData> effects = new ArrayList<>();
            if (root.get("potionEffects") instanceof ListTag effectList) {
                for (int i = 0; i < effectList.size(); i++) {
                    if (effectList.get(i) instanceof CompoundTag effectTag) {
                        String typeKey = effectTag.getString("type");
                        int duration = effectTag.getInt("duration");
                        int amplifier = effectTag.getInt("amplifier");
                        byte flags = effectTag.getByte("flags");
                        effects.add(new PlayerData.PotionEffectData(typeKey, duration, amplifier,
                            (flags & 0x01) != 0, (flags & 0x02) != 0, (flags & 0x04) != 0));
                    }
                }
            }
            // Explicitly set, even if effects is empty — empty means
            // "clear all target effects" on apply.
            playerData.setPotionEffects(effects);
        } else {
            playerData.setPotionEffects(null);
        }

        // Advancements
        if (root.get("advancements") instanceof CompoundTag advancementsTag) {
            java.util.Map<String, java.util.Map<String, Long>> advancements = new java.util.HashMap<>();
            for (String advKey : advancementsTag.keySet()) {
                if (advancementsTag.get(advKey) instanceof CompoundTag criteriaTag) {
                    java.util.Map<String, Long> criteria = new java.util.HashMap<>();
                    for (String criterionName : criteriaTag.keySet()) {
                        criteria.put(criterionName, criteriaTag.getLong(criterionName));
                    }
                    advancements.put(advKey, criteria);
                }
            }
            playerData.setAdvancements(advancements);
        }

        // Statistics
        if (root.get("statistics") instanceof CompoundTag statsTag) {
            java.util.Map<String, java.util.Map<String, Integer>> statistics = new java.util.HashMap<>();
            for (String category : statsTag.keySet()) {
                if (statsTag.get(category) instanceof CompoundTag catTag) {
                    java.util.Map<String, Integer> stats = new java.util.HashMap<>();
                    for (String statName : catTag.keySet()) {
                        stats.put(statName, catTag.getInt(statName));
                    }
                    statistics.put(category, stats);
                }
            }
            playerData.setStatistics(statistics);
        }

        // Attributes
        if (root.get("attributes") instanceof ListTag attrList) {
            List<PlayerData.AttributeData> attributes = new ArrayList<>();
            for (int i = 0; i < attrList.size(); i++) {
                if (attrList.get(i) instanceof CompoundTag attrTag) {
                    String key = attrTag.getString("key");
                    double base = attrTag.getDouble("base");
                    attributes.add(new PlayerData.AttributeData(key, base));
                }
            }
            playerData.setAttributes(attributes);
        }

        // PDC
        if (root.get("pdc") instanceof CompoundTag pdcTag) {
            java.util.Map<String, byte[]> pdc = new java.util.HashMap<>();
            for (String pdcKey : pdcTag.keySet()) {
                pdc.put(pdcKey, pdcTag.getByteArray(pdcKey));
            }
            playerData.setPersistentDataContainer(pdc);
        }

        // Location
        String worldName = root.getString("world");
        if (worldName != null && !worldName.isEmpty()) {
            playerData.setWorldName(worldName);
            playerData.setWorldUuid(root.getString("worldUuid"));
            playerData.setX(root.getDouble("x"));
            playerData.setY(root.getDouble("y"));
            playerData.setZ(root.getDouble("z"));
            playerData.setYaw(root.getFloat("yaw"));
            playerData.setPitch(root.getFloat("pitch"));
        }

        // Metadata
        playerData.setVersion(root.getLong("version"));
        playerData.setFencingToken(root.getLong("fencingToken"));
        playerData.setTimestamp(root.getLong("timestamp"));
        String saveCause = root.getString("saveCause");
        playerData.setSaveCause(saveCause != null && !saveCause.isEmpty() ? saveCause : "disconnect");

        return playerData;
    }

    // ==================== Binary Format Helpers ====================

    private static void requireCurrentFormat(CompoundTag root, String context) throws IOException {
        Tag formatTag = root.get(FORMAT_KEY);
        if (!(formatTag instanceof IntTag)) {
            throw new IOException(context + " missing integer " + FORMAT_KEY
                + " marker; legacy formats are not supported");
        }
        int format = root.getInt(FORMAT_KEY);
        if (format != FORMAT_BULK_ITEM_ARRAYS) {
            throw new IOException(context + " uses unsupported format " + format
                + " (required " + FORMAT_BULK_ITEM_ARRAYS + ")");
        }
    }

    private static byte requireState(CompoundTag root, String key) throws IOException {
        Tag stateTag = root.get(key);
        if (!(stateTag instanceof ByteTag)) {
            throw new IOException("Missing byte state marker '" + key + "'");
        }
        byte state = root.getByte(key);
        if (state != 0 && state != 1) {
            throw new IOException("Invalid state " + state + " for '" + key + "'");
        }
        return state;
    }

    private static ItemStack[] readBulkItems(CompoundTag root, String key) {
        Tag itemTag = root.get(key);
        if (!(itemTag instanceof ByteArrayTag)) {
            throw new ItemSerializationException("Invalid '" + key
                + "' item payload: expected one bulk ByteArrayTag, got "
                + (itemTag == null ? "null" : itemTag.getClass().getSimpleName()));
        }
        return ItemStackCompat.deserializeItems(root.getByteArray(key));
    }

    private static ItemStack readSingleItem(CompoundTag root, String key) {
        Tag itemTag = root.get(key);
        if (!(itemTag instanceof ByteArrayTag)) {
            throw new ItemSerializationException("Invalid '" + key
                + "' item payload: expected ByteArrayTag, got "
                + (itemTag == null ? "null" : itemTag.getClass().getSimpleName()));
        }
        byte[] bytes = root.getByteArray(key);
        if (bytes.length == 0) {
            throw new ItemSerializationException("Empty payload for present item '" + key + "'");
        }
        return ItemStackCompat.deserialize(bytes);
    }

    // ==================== Helpers ====================

    public static PlayerData.PotionEffectData toPotionEffectData(PotionEffect effect) {
        return new PlayerData.PotionEffectData(effect.getType().getKey().toString(),
            effect.getDuration(), effect.getAmplifier(), effect.isAmbient(),
            effect.hasParticles(), effect.hasIcon());
    }

    public static PotionEffect toPotionEffect(PlayerData.PotionEffectData data) {
        try {
            NamespacedKey key = NamespacedKey.fromString(data.getTypeKey());
            if (key == null) return null;
            PotionEffectType type = Registry.EFFECT.get(key);
            if (type == null) return null;
            return new PotionEffect(type, data.getDuration(), data.getAmplifier(),
                data.isAmbient(), data.isParticles(), data.isIcon());
        } catch (Exception e) { return null; }
    }

    // ==================== Phase 2: Per-Component Serialization ====================

    /** Serialize one independently fingerprinted player field as binary NBT. */
    public static byte[] serializeField(SyncField field, PlayerData data) throws IOException {
        CompoundTag value = NBT.createCompound();
        switch (field) {
            case INVENTORY -> value.putByteArray("value",
                ItemStackCompat.serializeItems(requireItems(data.getInventory(), field)));
            case ARMOR -> value.putByteArray("value",
                ItemStackCompat.serializeItems(requireItems(data.getArmor(), field)));
            case OFFHAND -> {
                if (ItemStackCompat.isEmpty(data.getOffhand())) {
                    value.putByte("state", (byte) 0);
                } else {
                    value.putByte("state", (byte) 1);
                    value.putByteArray("value", ItemStackCompat.serialize(data.getOffhand()));
                }
            }
            case ENDER_CHEST -> value.putByteArray("value",
                ItemStackCompat.serializeItems(requireItems(data.getEnderChest(), field)));
            case HEALTH -> value.putDouble("value", data.getHealth());
            case MAX_HEALTH -> value.putDouble("value", data.getMaxHealth());
            case FOOD_LEVEL -> value.putInt("value", data.getFoodLevel());
            case SATURATION -> value.putFloat("value", data.getSaturation());
            case EXHAUSTION -> value.putFloat("value", data.getExhaustion());
            case EXP_LEVEL -> value.putInt("value", data.getExpLevel());
            case EXP_PROGRESS -> value.putFloat("value", data.getExpProgress());
            case TOTAL_EXPERIENCE -> value.putInt("value", data.getTotalExperience());
            case POTION_EFFECTS -> {
                ListTag list = NBT.createList();
                java.util.List<PlayerData.PotionEffectData> effects =
                    new java.util.ArrayList<>(requireCollection(data.getPotionEffects(), field));
                effects.sort(java.util.Comparator
                    .comparing(PlayerData.PotionEffectData::getTypeKey)
                    .thenComparingInt(PlayerData.PotionEffectData::getDuration)
                    .thenComparingInt(PlayerData.PotionEffectData::getAmplifier)
                    .thenComparing(PlayerData.PotionEffectData::isAmbient)
                    .thenComparing(PlayerData.PotionEffectData::isParticles)
                    .thenComparing(PlayerData.PotionEffectData::isIcon));
                for (PlayerData.PotionEffectData effect : effects) {
                    CompoundTag tag = NBT.createCompound();
                    tag.putString("type", effect.getTypeKey());
                    tag.putInt("duration", effect.getDuration());
                    tag.putInt("amplifier", effect.getAmplifier());
                    byte flags = 0;
                    if (effect.isAmbient()) flags |= 0x01;
                    if (effect.isParticles()) flags |= 0x02;
                    if (effect.isIcon()) flags |= 0x04;
                    tag.putByte("flags", flags);
                    list.add(tag);
                }
                value.put("value", list);
            }
            case GAME_MODE -> value.putString("value",
                data.getGameMode() != null ? data.getGameMode().name() : "SURVIVAL");
            case FIRE_TICKS -> value.putInt("value", data.getFireTicks());
            case REMAINING_AIR -> value.putInt("value", data.getRemainingAir());
            case MAXIMUM_AIR -> value.putInt("value", data.getMaximumAir());
            case FLYING -> value.putBoolean("value", data.isFlying());
            case ALLOW_FLIGHT -> value.putBoolean("value", data.isAllowFlight());
            case ADVANCEMENTS -> {
                CompoundTag all = NBT.createCompound();
                for (var entry : new java.util.TreeMap<>(
                        requireMap(data.getAdvancements(), field)).entrySet()) {
                    CompoundTag criteria = NBT.createCompound();
                    for (var criterion : new java.util.TreeMap<>(entry.getValue()).entrySet()) {
                        criteria.putLong(criterion.getKey(), criterion.getValue());
                    }
                    all.put(entry.getKey(), criteria);
                }
                value.put("value", all);
            }
            case STATISTICS -> {
                CompoundTag all = NBT.createCompound();
                for (var category : new java.util.TreeMap<>(
                        requireMap(data.getStatistics(), field)).entrySet()) {
                    CompoundTag stats = NBT.createCompound();
                    for (var statistic : new java.util.TreeMap<>(category.getValue()).entrySet()) {
                        stats.putInt(statistic.getKey(), statistic.getValue());
                    }
                    all.put(category.getKey(), stats);
                }
                value.put("value", all);
            }
            case ATTRIBUTES -> {
                ListTag list = NBT.createList();
                java.util.List<PlayerData.AttributeData> attributes =
                    new java.util.ArrayList<>(requireCollection(data.getAttributes(), field));
                attributes.sort(java.util.Comparator
                    .comparing(PlayerData.AttributeData::getAttributeKey)
                    .thenComparingDouble(PlayerData.AttributeData::getBaseValue));
                for (PlayerData.AttributeData attribute : attributes) {
                    CompoundTag tag = NBT.createCompound();
                    tag.putString("key", attribute.getAttributeKey());
                    tag.putDouble("base", attribute.getBaseValue());
                    list.add(tag);
                }
                value.put("value", list);
            }
            case PDC -> {
                CompoundTag all = NBT.createCompound();
                for (var entry : new java.util.TreeMap<>(
                        requireMap(data.getPersistentDataContainer(), field)).entrySet()) {
                    all.putByteArray(entry.getKey(), entry.getValue());
                }
                value.put("value", all);
            }
            case WORLD_NAME -> value.putString("value", requireString(data.getWorldName(), field));
            case WORLD_UUID -> value.putString("value",
                data.getWorldUuid() == null ? "" : data.getWorldUuid());
            case LOCATION_X -> value.putDouble("value", data.getX());
            case LOCATION_Y -> value.putDouble("value", data.getY());
            case LOCATION_Z -> value.putDouble("value", data.getZ());
            case LOCATION_YAW -> value.putFloat("value", data.getYaw());
            case LOCATION_PITCH -> value.putFloat("value", data.getPitch());
        }

        CompoundTag root = NBT.createCompound();
        root.putInt(FORMAT_KEY, FORMAT_BULK_ITEM_ARRAYS);
        root.put(field.name(), value);
        return NBT.toBytes(root);
    }

    /** Verify and merge one independently stored field into a full baseline. */
    public static void deserializeField(SyncField field, byte[] bytes, PlayerData data)
            throws IOException {
        if (bytes == null || bytes.length == 0) {
            throw new IOException("Empty field payload for '" + field.name() + "'");
        }
        CompoundTag root = NBT.fromBytes(bytes);
        if (root == null) throw new IOException("Invalid NBT root for field '" + field.name() + "'");
        requireCurrentFormat(root, "field '" + field.name() + "'");
        if (!(root.get(field.name()) instanceof CompoundTag value)) {
            throw new IOException("Field payload missing compound root '" + field.name() + "'");
        }

        switch (field) {
            case INVENTORY -> data.setInventory(readRequiredBulkItems(value, field));
            case ARMOR -> data.setArmor(readRequiredBulkItems(value, field));
            case OFFHAND -> {
                byte state = requireState(value, "state");
                data.setOffhand(state == 1 ? readRequiredSingleItem(value, field) : null);
            }
            case ENDER_CHEST -> data.setEnderChest(readRequiredBulkItems(value, field));
            case HEALTH -> data.setHealth(readRequiredDouble(value, field));
            case MAX_HEALTH -> data.setMaxHealth(readRequiredDouble(value, field));
            case FOOD_LEVEL -> data.setFoodLevel(readRequiredInt(value, field));
            case SATURATION -> data.setSaturation(readRequiredFloat(value, field));
            case EXHAUSTION -> data.setExhaustion(readRequiredFloat(value, field));
            case EXP_LEVEL -> data.setExpLevel(readRequiredInt(value, field));
            case EXP_PROGRESS -> data.setExpProgress(readRequiredFloat(value, field));
            case TOTAL_EXPERIENCE -> data.setTotalExperience(readRequiredInt(value, field));
            case POTION_EFFECTS -> {
                if (!(value.get("value") instanceof ListTag list)) {
                    throw missingFieldValue(field);
                }
                java.util.List<PlayerData.PotionEffectData> effects = new java.util.ArrayList<>();
                for (int i = 0; i < list.size(); i++) {
                    if (!(list.get(i) instanceof CompoundTag effect)) {
                        throw new IOException("Invalid potion effect entry in field '" + field.name() + "'");
                    }
                    requireTag(effect, "type", StringTag.class, field);
                    requireTag(effect, "duration", IntTag.class, field);
                    requireTag(effect, "amplifier", IntTag.class, field);
                    requireTag(effect, "flags", ByteTag.class, field);
                    byte flags = effect.getByte("flags");
                    effects.add(new PlayerData.PotionEffectData(
                        effect.getString("type"), effect.getInt("duration"),
                        effect.getInt("amplifier"), (flags & 0x01) != 0,
                        (flags & 0x02) != 0, (flags & 0x04) != 0));
                }
                data.setPotionEffects(effects);
            }
            case GAME_MODE -> {
                String name = readRequiredString(value, field);
                try {
                    data.setGameMode(GameMode.valueOf(name));
                } catch (IllegalArgumentException invalid) {
                    throw new IOException("Unknown game mode '" + name + "' in field payload", invalid);
                }
            }
            case FIRE_TICKS -> data.setFireTicks(readRequiredInt(value, field));
            case REMAINING_AIR -> data.setRemainingAir(readRequiredInt(value, field));
            case MAXIMUM_AIR -> data.setMaximumAir(readRequiredInt(value, field));
            case FLYING -> data.setFlying(readRequiredBoolean(value, field));
            case ALLOW_FLIGHT -> data.setAllowFlight(readRequiredBoolean(value, field));
            case ADVANCEMENTS -> {
                CompoundTag all = readRequiredCompound(value, field);
                java.util.Map<String, java.util.Map<String, Long>> advancements = new java.util.HashMap<>();
                for (String key : all.keySet()) {
                    if (!(all.get(key) instanceof CompoundTag criteria)) {
                        throw new IOException("Invalid advancement entry '" + key + "'");
                    }
                    java.util.Map<String, Long> granted = new java.util.HashMap<>();
                    for (String criterion : criteria.keySet()) {
                        requireTag(criteria, criterion, LongTag.class, field);
                        granted.put(criterion, criteria.getLong(criterion));
                    }
                    advancements.put(key, granted);
                }
                data.setAdvancements(advancements);
            }
            case STATISTICS -> {
                CompoundTag all = readRequiredCompound(value, field);
                java.util.Map<String, java.util.Map<String, Integer>> statistics = new java.util.HashMap<>();
                for (String category : all.keySet()) {
                    if (!(all.get(category) instanceof CompoundTag stats)) {
                        throw new IOException("Invalid statistic category '" + category + "'");
                    }
                    java.util.Map<String, Integer> entries = new java.util.HashMap<>();
                    for (String statistic : stats.keySet()) {
                        requireTag(stats, statistic, IntTag.class, field);
                        entries.put(statistic, stats.getInt(statistic));
                    }
                    statistics.put(category, entries);
                }
                data.setStatistics(statistics);
            }
            case ATTRIBUTES -> {
                if (!(value.get("value") instanceof ListTag list)) throw missingFieldValue(field);
                java.util.List<PlayerData.AttributeData> attributes = new java.util.ArrayList<>();
                for (int i = 0; i < list.size(); i++) {
                    if (!(list.get(i) instanceof CompoundTag attribute)) {
                        throw new IOException("Invalid attribute entry in field payload");
                    }
                    requireTag(attribute, "key", StringTag.class, field);
                    requireTag(attribute, "base", DoubleTag.class, field);
                    attributes.add(new PlayerData.AttributeData(
                        attribute.getString("key"), attribute.getDouble("base")));
                }
                data.setAttributes(attributes);
            }
            case PDC -> {
                CompoundTag all = readRequiredCompound(value, field);
                java.util.Map<String, byte[]> pdc = new java.util.HashMap<>();
                for (String key : all.keySet()) {
                    requireTag(all, key, ByteArrayTag.class, field);
                    pdc.put(key, all.getByteArray(key));
                }
                data.setPersistentDataContainer(pdc);
            }
            case WORLD_NAME -> data.setWorldName(readRequiredString(value, field));
            case WORLD_UUID -> data.setWorldUuid(readRequiredString(value, field));
            case LOCATION_X -> data.setX(readRequiredDouble(value, field));
            case LOCATION_Y -> data.setY(readRequiredDouble(value, field));
            case LOCATION_Z -> data.setZ(readRequiredDouble(value, field));
            case LOCATION_YAW -> data.setYaw(readRequiredFloat(value, field));
            case LOCATION_PITCH -> data.setPitch(readRequiredFloat(value, field));
        }
    }

    private static ItemStack[] requireItems(ItemStack[] value, SyncField field) throws IOException {
        if (value == null) throw missingFieldValue(field);
        return value;
    }

    private static <T> java.util.Collection<T> requireCollection(
            java.util.Collection<T> value, SyncField field) throws IOException {
        if (value == null) throw missingFieldValue(field);
        return value;
    }

    private static <K, V> java.util.Map<K, V> requireMap(
            java.util.Map<K, V> value, SyncField field) throws IOException {
        if (value == null) throw missingFieldValue(field);
        return value;
    }

    private static String requireString(String value, SyncField field) throws IOException {
        if (value == null) throw missingFieldValue(field);
        return value;
    }

    private static void requireValue(CompoundTag value, SyncField field) throws IOException {
        if (value.get("value") == null) throw missingFieldValue(field);
    }

    private static void requireTag(CompoundTag value, String key,
            Class<? extends Tag> expectedType, SyncField field) throws IOException {
        Tag actual = value.get(key);
        if (!expectedType.isInstance(actual)) {
            throw new IOException("Field '" + field.name() + "' key '" + key
                + "' expected " + expectedType.getSimpleName() + " but found "
                + (actual == null ? "nothing" : actual.getClass().getSimpleName()));
        }
    }

    private static IOException missingFieldValue(SyncField field) {
        return new IOException("Field payload missing required value for '" + field.name() + "'");
    }

    private static ItemStack[] readRequiredBulkItems(CompoundTag value, SyncField field)
            throws IOException {
        requireValue(value, field);
        return readBulkItems(value, "value");
    }

    private static ItemStack readRequiredSingleItem(CompoundTag value, SyncField field)
            throws IOException {
        requireValue(value, field);
        return readSingleItem(value, "value");
    }

    private static int readRequiredInt(CompoundTag value, SyncField field) throws IOException {
        requireTag(value, "value", IntTag.class, field);
        return value.getInt("value");
    }

    private static float readRequiredFloat(CompoundTag value, SyncField field) throws IOException {
        requireTag(value, "value", FloatTag.class, field);
        return value.getFloat("value");
    }

    private static double readRequiredDouble(CompoundTag value, SyncField field) throws IOException {
        requireTag(value, "value", DoubleTag.class, field);
        return value.getDouble("value");
    }

    private static boolean readRequiredBoolean(CompoundTag value, SyncField field) throws IOException {
        requireTag(value, "value", ByteTag.class, field);
        return value.getBoolean("value");
    }

    private static String readRequiredString(CompoundTag value, SyncField field) throws IOException {
        requireTag(value, "value", StringTag.class, field);
        return value.getString("value");
    }

    private static CompoundTag readRequiredCompound(CompoundTag value, SyncField field)
            throws IOException {
        if (!(value.get("value") instanceof CompoundTag compound)) throw missingFieldValue(field);
        return compound;
    }

    /**
     * Serialize a single component to a standalone NBT byte[].
     *
     * <p>Each component is wrapped in a CompoundTag with a single key
     * (the component name) whose value is the component's NBT subtree.
     * This keeps the per-component blob self-describing — readers can
     * identify which component a blob represents without external metadata.
     *
     * <p>Components not yet migrated to per-component storage continue to
     * live in the legacy single-Blob {@link #serialize(PlayerData)} format.
     * The SyncManager decides which path to use based on the dirty mask
     * and the player's {@code component_bitmap}.
     *
     * @param componentName one of {@link com.fastsync.sync.dirty.ComponentDirtyMask.Component#name()}
     * @param data          the full PlayerData (only the named component is read)
     * @return versioned NBT byte[] for the single component; null only for an
     *         unknown component name. An empty compound is an explicit clear.
     */
    public static byte[] serializeComponent(String componentName, PlayerData data) throws IOException {
        CompoundTag root = NBT.createCompound();
        CompoundTag componentRoot = serializeComponentFields(componentName, data);
        if (componentRoot == null) return null;
        root.putInt(FORMAT_KEY, FORMAT_BULK_ITEM_ARRAYS);
        root.put(componentName, componentRoot);
        return NBT.toBytes(root);
    }

    /**
     * Deserialize a single component's NBT byte[] and merge it into the
     * provided PlayerData. Other fields in {@code data} are left untouched.
     */
    public static void deserializeComponent(String componentName, byte[] bytes, PlayerData data) throws IOException {
        if (bytes == null || bytes.length == 0) {
            throw new IOException("Empty component payload for '" + componentName + "'");
        }
        CompoundTag root = NBT.fromBytes(bytes);
        if (root == null) {
            throw new IOException("Invalid NBT root for component '" + componentName + "'");
        }
        requireCurrentFormat(root, "component '" + componentName + "'");
        Tag tag = root.get(componentName);
        if (!(tag instanceof CompoundTag componentRoot)) {
            throw new IOException("Component payload missing compound root '"
                + componentName + "'");
        }
        deserializeComponentFields(componentName, componentRoot, data);
    }

    /**
     * Write a single component's fields into a fresh CompoundTag.
     * Returns null if the component has no data (e.g. PDC is empty).
     */
    private static CompoundTag serializeComponentFields(String name, PlayerData data) throws IOException {
        CompoundTag c = NBT.createCompound();
        switch (name) {
            case "INVENTORY" -> {
                if (data.getInventory() != null) {
                    c.putByteArray("inventory", ItemStackCompat.serializeItems(data.getInventory()));
                }
                if (data.getArmor() != null) {
                    c.putByteArray("armor", ItemStackCompat.serializeItems(data.getArmor()));
                }
                // CRITICAL: offhand must have an explicit present flag.
                //
                // If we only write the offhand field when getOffhand() != null
                // (the old behavior), then a player who clears their offhand
                // produces a component payload with NO offhand field. On the
                // next load, deserializeComponentFields() sees no offhand field
                // and leaves data.offhand untouched — which means the BASELINE
                // Blob's old offhand item silently persists in the player's
                // offhand slot. The empty-state signal is lost.
                //
                // offhandState=1 means a non-empty payload is present; 0 means
                // the collected offhand is empty. The marker is mandatory.
                if (!ItemStackCompat.isEmpty(data.getOffhand())) {
                    c.putByte("offhandState", (byte) 1);
                    c.putByteArray("offhand", ItemStackCompat.serialize(data.getOffhand()));
                } else {
                    c.putByte("offhandState", (byte) 0);
                }
            }
            case "ENDER_CHEST" -> {
                // Symmetric with INVENTORY's offhandState marker.
                // Without this, a component payload produced when
                // data.getEnderChest() == null (collect path skipped) would not
                // write the enderChest field at all, and deserialize would leave
                // the baseline Blob's stale enderChest in place. The present
                // flag distinguishes "explicitly empty" from "no data".
                if (data.getEnderChest() != null) {
                    c.putByte("enderChestState", (byte) 1);
                    c.putByteArray("enderChest",
                        ItemStackCompat.serializeItems(data.getEnderChest()));
                } else {
                    c.putByte("enderChestState", (byte) 0);
                }
            }
            case "VITALS" -> {
                c.putDouble("health", data.getHealth());
                c.putDouble("maxHealth", data.getMaxHealth());
            }
            case "FOOD" -> {
                c.putInt("foodLevel", data.getFoodLevel());
                c.putFloat("saturation", data.getSaturation());
                c.putFloat("exhaustion", data.getExhaustion());
            }
            case "EXPERIENCE" -> {
                c.putInt("expLevel", data.getExpLevel());
                c.putFloat("expProgress", data.getExpProgress());
                c.putInt("totalExperience", data.getTotalExperience());
            }
            case "POTION_EFFECTS" -> {
                if (data.getPotionEffects() != null && !data.getPotionEffects().isEmpty()) {
                    ListTag effectList = NBT.createList();
                    for (PlayerData.PotionEffectData effect : data.getPotionEffects()) {
                        CompoundTag e = NBT.createCompound();
                        e.putString("type", effect.getTypeKey());
                        e.putInt("duration", effect.getDuration());
                        e.putInt("amplifier", effect.getAmplifier());
                        byte flags = 0;
                        if (effect.isAmbient()) flags |= 0x01;
                        if (effect.isParticles()) flags |= 0x02;
                        if (effect.isIcon()) flags |= 0x04;
                        e.putByte("flags", flags);
                        effectList.add(e);
                    }
                    c.put("potionEffects", effectList);
                }
            }
            case "GAME_MODE" -> c.putString("gameMode",
                data.getGameMode() != null ? data.getGameMode().name() : "SURVIVAL");
            case "FIRE_TICKS" -> c.putInt("fireTicks", data.getFireTicks());
            case "AIR" -> {
                c.putInt("remainingAir", data.getRemainingAir());
                c.putInt("maximumAir", data.getMaximumAir());
            }
            case "FLIGHT" -> {
                c.putBoolean("flying", data.isFlying());
                c.putBoolean("allowFlight", data.isAllowFlight());
            }
            case "ADVANCEMENTS" -> {
                if (data.getAdvancements() != null && !data.getAdvancements().isEmpty()) {
                    CompoundTag a = NBT.createCompound();
                    for (var entry : data.getAdvancements().entrySet()) {
                        CompoundTag criteria = NBT.createCompound();
                        for (var crit : entry.getValue().entrySet()) {
                            criteria.putLong(crit.getKey(), crit.getValue());
                        }
                        a.put(entry.getKey(), criteria);
                    }
                    c.put("advancements", a);
                }
            }
            case "STATISTICS" -> {
                if (data.getStatistics() != null && !data.getStatistics().isEmpty()) {
                    CompoundTag s = NBT.createCompound();
                    for (var cat : data.getStatistics().entrySet()) {
                        CompoundTag catTag = NBT.createCompound();
                        for (var stat : cat.getValue().entrySet()) {
                            catTag.putInt(stat.getKey(), stat.getValue());
                        }
                        s.put(cat.getKey(), catTag);
                    }
                    c.put("statistics", s);
                }
            }
            case "ATTRIBUTES" -> {
                if (data.getAttributes() != null && !data.getAttributes().isEmpty()) {
                    ListTag attrList = NBT.createList();
                    for (PlayerData.AttributeData attr : data.getAttributes()) {
                        CompoundTag a = NBT.createCompound();
                        a.putString("key", attr.getAttributeKey());
                        a.putDouble("base", attr.getBaseValue());
                        attrList.add(a);
                    }
                    c.put("attributes", attrList);
                }
            }
            case "PDC" -> {
                if (data.getPersistentDataContainer() != null && !data.getPersistentDataContainer().isEmpty()) {
                    CompoundTag pdcTag = NBT.createCompound();
                    for (var entry : data.getPersistentDataContainer().entrySet()) {
                        pdcTag.putByteArray(entry.getKey(), entry.getValue());
                    }
                    c.put("pdc", pdcTag);
                }
            }
            case "LOCATION" -> {
                if (data.getWorldName() != null) {
                    c.putString("world", data.getWorldName());
                    c.putString("worldUuid", data.getWorldUuid() != null ? data.getWorldUuid() : "");
                    c.putDouble("x", data.getX());
                    c.putDouble("y", data.getY());
                    c.putDouble("z", data.getZ());
                    c.putFloat("yaw", data.getYaw());
                    c.putFloat("pitch", data.getPitch());
                }
            }
            default -> {
                // Unknown component — return null so caller skips it.
                return null;
            }
        }
        return c;
    }

    /**
     * Read a single component's fields from its CompoundTag into PlayerData.
     */
    private static void deserializeComponentFields(String name, CompoundTag c, PlayerData data) throws IOException {
        switch (name) {
            case "INVENTORY" -> {
                if (c.get("inventory") != null) {
                    data.setInventory(readBulkItems(c, "inventory"));
                }
                if (c.get("armor") != null) {
                    data.setArmor(readBulkItems(c, "armor"));
                }
                // The mandatory state marker distinguishes an empty offhand
                // from a missing/corrupt component field.
                if (requireState(c, "offhandState") == 1) {
                    data.setOffhand(readSingleItem(c, "offhand"));
                } else {
                    // Explicit empty state — clear the offhand slot.
                    data.setOffhand(null);
                }
            }
            case "ENDER_CHEST" -> {
                // The mandatory state marker distinguishes an uncollected
                // ender chest from a present fixed-slot bulk payload.
                if (requireState(c, "enderChestState") == 1) {
                    data.setEnderChest(readBulkItems(c, "enderChest"));
                } else {
                    // Explicit empty state — clear the ender chest.
                    data.setEnderChest(null);
                }
            }
            case "VITALS" -> {
                data.setHealth(c.getDouble("health"));
                data.setMaxHealth(c.getDouble("maxHealth"));
            }
            case "FOOD" -> {
                data.setFoodLevel(c.getInt("foodLevel"));
                data.setSaturation(c.getFloat("saturation"));
                data.setExhaustion(c.getFloat("exhaustion"));
            }
            case "EXPERIENCE" -> {
                data.setExpLevel(c.getInt("expLevel"));
                data.setExpProgress(c.getFloat("expProgress"));
                data.setTotalExperience(c.getInt("totalExperience"));
            }
            case "POTION_EFFECTS" -> {
                // The component envelope proves collection; empty means clear.
                // This handles the case where a player's potion effects were
                // removed — the empty component payload must clear the old state.
                java.util.List<PlayerData.PotionEffectData> effects = new java.util.ArrayList<>();
                if (c.get("potionEffects") instanceof ListTag list) {
                    for (int i = 0; i < list.size(); i++) {
                        if (list.get(i) instanceof CompoundTag e) {
                            byte flags = e.getByte("flags");
                            effects.add(new PlayerData.PotionEffectData(
                                e.getString("type"), e.getInt("duration"), e.getInt("amplifier"),
                                (flags & 0x01) != 0, (flags & 0x02) != 0, (flags & 0x04) != 0));
                        }
                    }
                }
                data.setPotionEffects(effects);
            }
            case "GAME_MODE" -> {
                // Stored as a GameMode name string. Matches the full-Blob path
                // (both write String now); the legacy ordinal-byte form is no
                // longer read on the hot path. An unknown value is surfaced as
                // an exception so a corrupt component is rejected rather than
                // silently falling back to SURVIVAL.
                String gmName = c.getString("gameMode");
                if (gmName == null || gmName.isEmpty()) {
                    data.setGameMode(GameMode.SURVIVAL);
                } else {
                    try {
                        data.setGameMode(GameMode.valueOf(gmName));
                    } catch (IllegalArgumentException e) {
                        throw new IOException("Unknown gameMode value '" + gmName
                            + "' in GAME_MODE component (expected a GameMode name)", e);
                    }
                }
            }
            case "FIRE_TICKS" -> data.setFireTicks(c.getInt("fireTicks"));
            case "AIR" -> {
                data.setRemainingAir(c.getInt("remainingAir"));
                data.setMaximumAir(c.getInt("maximumAir"));
            }
            case "FLIGHT" -> {
                data.setFlying(c.getBoolean("flying"));
                data.setAllowFlight(c.getBoolean("allowFlight"));
            }
            case "ADVANCEMENTS" -> {
                // The component envelope proves collection; empty means clear.
                java.util.Map<String, java.util.Map<String, Long>> advs = new java.util.HashMap<>();
                if (c.get("advancements") instanceof CompoundTag a) {
                    for (String key : a.keySet()) {
                        if (a.get(key) instanceof CompoundTag crit) {
                            java.util.Map<String, Long> m = new java.util.HashMap<>();
                            for (String cn : crit.keySet()) m.put(cn, crit.getLong(cn));
                            advs.put(key, m);
                        }
                    }
                }
                data.setAdvancements(advs);
            }
            case "STATISTICS" -> {
                java.util.Map<String, java.util.Map<String, Integer>> stats = new java.util.HashMap<>();
                if (c.get("statistics") instanceof CompoundTag s) {
                    for (String cat : s.keySet()) {
                        if (s.get(cat) instanceof CompoundTag catTag) {
                            java.util.Map<String, Integer> m = new java.util.HashMap<>();
                            for (String sn : catTag.keySet()) m.put(sn, catTag.getInt(sn));
                            stats.put(cat, m);
                        }
                    }
                }
                data.setStatistics(stats);
            }
            case "ATTRIBUTES" -> {
                java.util.List<PlayerData.AttributeData> attrs = new java.util.ArrayList<>();
                if (c.get("attributes") instanceof ListTag list) {
                    for (int i = 0; i < list.size(); i++) {
                        if (list.get(i) instanceof CompoundTag a) {
                            attrs.add(new PlayerData.AttributeData(
                                a.getString("key"), a.getDouble("base")));
                        }
                    }
                }
                data.setAttributes(attrs);
            }
            case "PDC" -> {
                java.util.Map<String, byte[]> pdc = new java.util.HashMap<>();
                if (c.get("pdc") instanceof CompoundTag pdcTag) {
                    for (String key : pdcTag.keySet()) pdc.put(key, pdcTag.getByteArray(key));
                }
                data.setPersistentDataContainer(pdc);
            }
            case "LOCATION" -> {
                if (c.getString("world") != null && !c.getString("world").isEmpty()) {
                    data.setWorldName(c.getString("world"));
                    data.setWorldUuid(c.getString("worldUuid"));
                    data.setX(c.getDouble("x"));
                    data.setY(c.getDouble("y"));
                    data.setZ(c.getDouble("z"));
                    data.setYaw(c.getFloat("yaw"));
                    data.setPitch(c.getFloat("pitch"));
                }
            }
            default -> { /* unknown component: skip */ }
        }
    }
}
