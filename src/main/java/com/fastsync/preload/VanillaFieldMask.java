package com.fastsync.preload;

/** Vanilla player fields that can be installed before the backend login starts. */
public final class VanillaFieldMask {
    public static final long INVENTORY = 1L;
    public static final long ENDER_CHEST = 1L << 1;
    public static final long HEALTH = 1L << 2;
    public static final long FOOD = 1L << 3;
    public static final long EXPERIENCE = 1L << 4;
    public static final long GAME_MODE = 1L << 5;
    public static final long FIRE_TICKS = 1L << 6;
    public static final long AIR = 1L << 7;
    public static final long FLIGHT = 1L << 8;

    private VanillaFieldMask() {}

    public static boolean contains(long mask, long field) {
        return (mask & field) == field;
    }
}
