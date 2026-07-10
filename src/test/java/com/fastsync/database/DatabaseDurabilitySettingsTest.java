package com.fastsync.database;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DatabaseDurabilitySettingsTest {

    @Test
    void acceptsCrashDurableMysqlSettings() {
        assertTrue(DatabaseManager.durabilityViolations(1, 1, true).isEmpty());
    }

    @Test
    void acceptsDurableMariadbFlushModeThree() {
        assertTrue(DatabaseManager.durabilityViolations(3, 1, true).isEmpty());
    }

    @Test
    void reportsEveryUnsafeDurabilityLayer() {
        var violations = DatabaseManager.durabilityViolations(2, 0, false);

        assertEquals(2, violations.size());
        assertTrue(violations.get(0).contains("innodb_flush_log_at_trx_commit=2"));
        assertTrue(violations.get(1).contains("log_bin=OFF"));
    }

    @Test
    void requiresSynchronousBinlogWhenEnabled() {
        var violations = DatabaseManager.durabilityViolations(1, 0, true);

        assertEquals(1, violations.size());
        assertTrue(violations.getFirst().contains("sync_binlog=0"));
    }

    @Test
    void acceptsWrappedPayloadCapWithPacketHeadroom() {
        assertNull(DatabaseManager.packetSizeViolation(
            2_621_440, 4L * 1_024L * 1_024L));
    }

    @Test
    void rejectsWrappedPayloadCapThatCanOverflowMysqlPacket() {
        String violation = DatabaseManager.packetSizeViolation(
            4 * 1_024 * 1_024, 4L * 1_024L * 1_024L);

        assertNotNull(violation);
        assertTrue(violation.contains("max_allowed_packet"));
        assertTrue(violation.contains("reserved headroom"));
    }
}
