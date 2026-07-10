package com.fastsync.sync.dirty;

import com.fastsync.database.DatabaseManager;
import org.junit.jupiter.api.Test;

import java.util.EnumSet;
import java.util.HashSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SyncFieldTest {

    @Test
    void storageBitsAreUniqueAndFitThePersistedBitmap() {
        HashSet<Integer> bits = new HashSet<>();
        long mask = 0L;
        for (SyncField field : SyncField.values()) {
            assertTrue(bits.add(field.storageBit()), "duplicate bit for " + field);
            mask |= field.storageMask();
        }
        assertEquals(SyncField.values().length, Long.bitCount(mask));
        assertEquals(mask, SyncField.knownMask());
    }

    @Test
    void dirtyComponentsExpandToEveryOwnedField() {
        var fields = SyncField.forComponents(EnumSet.of(
            ComponentDirtyMask.Component.VITALS,
            ComponentDirtyMask.Component.EXPERIENCE));

        assertEquals(EnumSet.of(
            SyncField.HEALTH, SyncField.MAX_HEALTH,
            SyncField.EXP_LEVEL, SyncField.EXP_PROGRESS,
            SyncField.TOTAL_EXPERIENCE), fields);
    }

    @Test
    void databaseWriteRejectsAFieldMaskMismatch() {
        byte[] payload = new byte[]{1};
        assertThrows(IllegalArgumentException.class, () ->
            new DatabaseManager.ComponentWrite(
                SyncField.HEALTH.name(), payload,
                DatabaseManager.computeChecksum(payload),
                DatabaseManager.computeFingerprint(payload),
                SyncField.MAX_HEALTH.storageMask()));
    }
}
