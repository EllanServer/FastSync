package com.fastsync.sync.dirty;

import java.util.EnumSet;
import java.util.Set;

/**
 * Stable field-level storage identities used by incremental persistence.
 *
 * <p>Dirty events intentionally remain component-grained because that path
 * runs on the server thread. A save expands each dirty component into these
 * fields, serializes them asynchronously, and lets the database compare their
 * SHA-256 fingerprints before deciding which rows actually need a write.
 */
public enum SyncField {
    INVENTORY(0, ComponentDirtyMask.Component.INVENTORY),
    ENDER_CHEST(1, ComponentDirtyMask.Component.ENDER_CHEST),
    HEALTH(2, ComponentDirtyMask.Component.VITALS),
    FOOD_LEVEL(3, ComponentDirtyMask.Component.FOOD),
    EXP_LEVEL(4, ComponentDirtyMask.Component.EXPERIENCE),
    POTION_EFFECTS(5, ComponentDirtyMask.Component.POTION_EFFECTS),
    GAME_MODE(6, ComponentDirtyMask.Component.GAME_MODE),
    FIRE_TICKS(7, ComponentDirtyMask.Component.FIRE_TICKS),
    REMAINING_AIR(8, ComponentDirtyMask.Component.AIR),
    FLYING(9, ComponentDirtyMask.Component.FLIGHT),
    ADVANCEMENTS(10, ComponentDirtyMask.Component.ADVANCEMENTS),
    STATISTICS(11, ComponentDirtyMask.Component.STATISTICS),
    ATTRIBUTES(12, ComponentDirtyMask.Component.ATTRIBUTES),
    PDC(13, ComponentDirtyMask.Component.PDC),
    WORLD_NAME(14, ComponentDirtyMask.Component.LOCATION),

    ARMOR(15, ComponentDirtyMask.Component.INVENTORY),
    OFFHAND(16, ComponentDirtyMask.Component.INVENTORY),
    MAX_HEALTH(17, ComponentDirtyMask.Component.VITALS),
    SATURATION(18, ComponentDirtyMask.Component.FOOD),
    EXHAUSTION(19, ComponentDirtyMask.Component.FOOD),
    EXP_PROGRESS(20, ComponentDirtyMask.Component.EXPERIENCE),
    TOTAL_EXPERIENCE(21, ComponentDirtyMask.Component.EXPERIENCE),
    MAXIMUM_AIR(22, ComponentDirtyMask.Component.AIR),
    ALLOW_FLIGHT(23, ComponentDirtyMask.Component.FLIGHT),
    WORLD_UUID(24, ComponentDirtyMask.Component.LOCATION),
    LOCATION_X(25, ComponentDirtyMask.Component.LOCATION),
    LOCATION_Y(26, ComponentDirtyMask.Component.LOCATION),
    LOCATION_Z(27, ComponentDirtyMask.Component.LOCATION),
    LOCATION_YAW(28, ComponentDirtyMask.Component.LOCATION),
    LOCATION_PITCH(29, ComponentDirtyMask.Component.LOCATION);

    private final int storageBit;
    private final ComponentDirtyMask.Component component;
    private static final java.util.Map<ComponentDirtyMask.Component, java.util.List<SyncField>>
        FIELDS_BY_COMPONENT;

    static {
        java.util.EnumMap<ComponentDirtyMask.Component, java.util.List<SyncField>> grouped =
            new java.util.EnumMap<>(ComponentDirtyMask.Component.class);
        for (ComponentDirtyMask.Component component : ComponentDirtyMask.Component.values()) {
            grouped.put(component, new java.util.ArrayList<>());
        }
        for (SyncField field : values()) grouped.get(field.component).add(field);
        grouped.replaceAll((component, fields) -> java.util.List.copyOf(fields));
        FIELDS_BY_COMPONENT = java.util.Collections.unmodifiableMap(grouped);
    }

    SyncField(int storageBit, ComponentDirtyMask.Component component) {
        if (storageBit < 0 || storageBit >= Long.SIZE) {
            throw new IllegalArgumentException("storageBit must be in [0, 63]");
        }
        this.storageBit = storageBit;
        this.component = component;
    }

    public int storageBit() {
        return storageBit;
    }

    public long storageMask() {
        return 1L << storageBit;
    }

    public ComponentDirtyMask.Component component() {
        return component;
    }

    public static java.util.List<SyncField> forComponent(
            ComponentDirtyMask.Component component) {
        return FIELDS_BY_COMPONENT.get(component);
    }

    public static Set<SyncField> forComponents(Set<ComponentDirtyMask.Component> components) {
        EnumSet<SyncField> fields = EnumSet.noneOf(SyncField.class);
        if (components == null || components.isEmpty()) return fields;
        for (ComponentDirtyMask.Component component : components) {
            fields.addAll(forComponent(component));
        }
        return fields;
    }

    public static long knownMask() {
        long mask = 0L;
        for (SyncField field : values()) mask |= field.storageMask();
        return mask;
    }
}
