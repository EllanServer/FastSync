package com.fastsync.preload;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PreloadProtocolTest {

    @Test
    void roundTripsEveryField() {
        PreloadProtocol.Message expected = new PreloadProtocol.Message(
            PreloadProtocol.TARGET_RESULT,
            UUID.randomUUID(), UUID.randomUUID(),
            "survival-a", "survival-b", 123456789L,
            true, 42L, 99L,
            VanillaFieldMask.INVENTORY | VanillaFieldMask.EXPERIENCE,
            "READY", "player data is ready");

        assertEquals(expected, PreloadProtocol.decode(PreloadProtocol.encode(expected)));
    }

    @Test
    void rejectsTrailingAndOversizedFrames() {
        PreloadProtocol.Message command = PreloadProtocol.command(
            PreloadProtocol.SOURCE_PREPARE,
            UUID.randomUUID(), UUID.randomUUID(), "a", "b", 10L, "");
        byte[] valid = PreloadProtocol.encode(command);

        assertThrows(IllegalArgumentException.class,
            () -> PreloadProtocol.decode(Arrays.copyOf(valid, valid.length + 1)));
        assertThrows(IllegalArgumentException.class,
            () -> PreloadProtocol.decode(new byte[PreloadProtocol.MAX_FRAME_BYTES + 1]));
    }

    @Test
    void sourceConfirmationCarriesCommittedVersion() {
        PreloadProtocol.Message source = PreloadProtocol.command(
            PreloadProtocol.SOURCE_PREPARE,
            UUID.randomUUID(), UUID.randomUUID(), "a", "b", 100L, "");
        PreloadProtocol.Message confirmation = PreloadProtocol.sourceCommitted(source, 42L);

        PreloadProtocol.Message decoded = PreloadProtocol.decode(
            PreloadProtocol.encode(confirmation));
        assertEquals(PreloadProtocol.SOURCE_COMMITTED, decoded.type());
        assertEquals(42L, decoded.dataVersion());

        PreloadProtocol.Message acknowledgement = PreloadProtocol.result(
            PreloadProtocol.SOURCE_COMMITTED_RESULT, decoded, true,
            42L, 0L, 0L, "CONFIRMED", "accepted");
        assertTrue(acknowledgement.isResult());
    }
}
