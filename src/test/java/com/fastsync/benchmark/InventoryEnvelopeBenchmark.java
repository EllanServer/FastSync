package com.fastsync.benchmark;

import net.momirealms.sparrow.nbt.CompoundTag;
import net.momirealms.sparrow.nbt.ListTag;
import net.momirealms.sparrow.nbt.NBT;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.concurrent.TimeUnit;

/** Measures only the outer NBT envelope removed by bulk Paper item encoding. */
@BenchmarkMode(Mode.Throughput)
@OutputTimeUnit(TimeUnit.SECONDS)
@State(Scope.Thread)
public class InventoryEnvelopeBenchmark {

    @Param({"256", "4096", "65536"})
    public int bytesPerSlot;

    private byte[][] perSlotPayloads;
    private byte[] bulkPayload;

    @Setup(Level.Trial)
    public void setup() {
        int slots = 36; // one player storage inventory group
        perSlotPayloads = new byte[slots][];
        ByteBuffer bulk = ByteBuffer.allocate(slots * (Integer.BYTES + bytesPerSlot));
        for (int slot = 0; slot < slots; slot++) {
            byte[] payload = new byte[bytesPerSlot];
            Arrays.fill(payload, (byte) (slot & 0x0F));
            perSlotPayloads[slot] = payload;
            bulk.putInt(payload.length);
            bulk.put(payload);
        }
        bulkPayload = bulk.array();
    }

    @Benchmark
    public byte[] perSlotByteArrayTags() throws java.io.IOException {
        CompoundTag root = NBT.createCompound();
        ListTag items = NBT.createList();
        for (byte[] payload : perSlotPayloads) {
            items.add(NBT.createByteArray(payload));
        }
        root.put("inventory", items);
        return NBT.toBytes(root);
    }

    @Benchmark
    public byte[] oneBulkByteArrayTag() throws java.io.IOException {
        CompoundTag root = NBT.createCompound();
        root.putByteArray("inventory", bulkPayload);
        return NBT.toBytes(root);
    }
}
