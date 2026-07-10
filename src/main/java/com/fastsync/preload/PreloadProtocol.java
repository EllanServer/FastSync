package com.fastsync.preload;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;
import java.util.UUID;

/** Binary WebSocket protocol shared by the proxy and backend preload modules. */
public final class PreloadProtocol {

    public static final int MAGIC = 0x4653504c; // FSPL
    public static final int VERSION = 2;
    public static final int MAX_FRAME_BYTES = 16 * 1024;

    public static final int SOURCE_PREPARE = 1;
    public static final int TARGET_PRELOAD = 2;
    public static final int CANCEL = 3;
    public static final int COMMIT = 4;
    public static final int SOURCE_COMMITTED = 5;

    public static final int SOURCE_RESULT = 101;
    public static final int TARGET_RESULT = 102;
    public static final int CANCEL_RESULT = 103;
    public static final int SOURCE_COMMITTED_RESULT = 104;

    private static final int MAX_SERVER_BYTES = 128;
    private static final int MAX_CODE_BYTES = 64;
    private static final int MAX_DETAIL_BYTES = 1024;

    private PreloadProtocol() {}

    public record Message(
            int type,
            UUID transferId,
            UUID playerId,
            String sourceServer,
            String targetServer,
            long deadlineEpochMs,
            boolean success,
            long dataVersion,
            long fencingToken,
            long vanillaFieldMask,
            String code,
            String detail) {

        public Message {
            requireType(type);
            Objects.requireNonNull(transferId, "transferId");
            Objects.requireNonNull(playerId, "playerId");
            sourceServer = sourceServer == null ? "" : sourceServer;
            targetServer = targetServer == null ? "" : targetServer;
            code = code == null ? "" : code;
            detail = detail == null ? "" : detail;
            requireUtf8Length(sourceServer, MAX_SERVER_BYTES, "sourceServer");
            requireUtf8Length(targetServer, MAX_SERVER_BYTES, "targetServer");
            requireUtf8Length(code, MAX_CODE_BYTES, "code");
            requireUtf8Length(detail, MAX_DETAIL_BYTES, "detail");
        }

        public boolean isResult() {
            return type == SOURCE_RESULT || type == TARGET_RESULT || type == CANCEL_RESULT
                || type == SOURCE_COMMITTED_RESULT;
        }
    }

    public static Message command(int type, UUID transferId, UUID playerId,
                                  String sourceServer, String targetServer,
                                  long deadlineEpochMs, String detail) {
        if (type != SOURCE_PREPARE && type != TARGET_PRELOAD
                && type != CANCEL && type != COMMIT && type != SOURCE_COMMITTED) {
            throw new IllegalArgumentException("Not a command message type: " + type);
        }
        return new Message(type, transferId, playerId, sourceServer, targetServer,
            deadlineEpochMs, false, 0, 0, 0, "", detail);
    }

    public static Message sourceCommitted(Message sourceCommand, long dataVersion) {
        if (sourceCommand.type() != SOURCE_PREPARE && sourceCommand.type() != SOURCE_RESULT) {
            throw new IllegalArgumentException("Source confirmation requires a source message");
        }
        return new Message(SOURCE_COMMITTED, sourceCommand.transferId(), sourceCommand.playerId(),
            sourceCommand.sourceServer(), sourceCommand.targetServer(),
            sourceCommand.deadlineEpochMs(), true, dataVersion, 0, 0,
            "SOURCE_COMMITTED", "source snapshot version committed");
    }

    public static Message result(int type, Message command, boolean success,
                                 long dataVersion, long fencingToken,
                                 long vanillaFieldMask, String code, String detail) {
        if (type != SOURCE_RESULT && type != TARGET_RESULT && type != CANCEL_RESULT
                && type != SOURCE_COMMITTED_RESULT) {
            throw new IllegalArgumentException("Not a result message type: " + type);
        }
        return new Message(type, command.transferId(), command.playerId(),
            command.sourceServer(), command.targetServer(), command.deadlineEpochMs(),
            success, dataVersion, fencingToken, vanillaFieldMask, code, detail);
    }

    public static byte[] encode(Message message) {
        Objects.requireNonNull(message, "message");
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream(256);
            try (DataOutputStream out = new DataOutputStream(bytes)) {
                out.writeInt(MAGIC);
                out.writeByte(VERSION);
                out.writeByte(message.type());
                writeUuid(out, message.transferId());
                writeUuid(out, message.playerId());
                writeString(out, message.sourceServer(), MAX_SERVER_BYTES);
                writeString(out, message.targetServer(), MAX_SERVER_BYTES);
                out.writeLong(message.deadlineEpochMs());
                out.writeBoolean(message.success());
                out.writeLong(message.dataVersion());
                out.writeLong(message.fencingToken());
                out.writeLong(message.vanillaFieldMask());
                writeString(out, message.code(), MAX_CODE_BYTES);
                writeString(out, message.detail(), MAX_DETAIL_BYTES);
            }
            byte[] encoded = bytes.toByteArray();
            if (encoded.length > MAX_FRAME_BYTES) {
                throw new IllegalArgumentException("Preload frame exceeds " + MAX_FRAME_BYTES + " bytes");
            }
            return encoded;
        } catch (IOException impossible) {
            throw new IllegalStateException("Unexpected in-memory protocol encoding failure", impossible);
        }
    }

    public static Message decode(byte[] frame) {
        if (frame == null || frame.length == 0 || frame.length > MAX_FRAME_BYTES) {
            throw new IllegalArgumentException("Invalid preload frame length");
        }
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(frame))) {
            int magic = in.readInt();
            if (magic != MAGIC) {
                throw new IllegalArgumentException("Invalid preload frame magic");
            }
            int version = in.readUnsignedByte();
            if (version != VERSION) {
                throw new IllegalArgumentException("Unsupported preload protocol version: " + version);
            }
            int type = in.readUnsignedByte();
            requireType(type);
            Message decoded = new Message(
                type,
                readUuid(in),
                readUuid(in),
                readString(in, MAX_SERVER_BYTES),
                readString(in, MAX_SERVER_BYTES),
                in.readLong(),
                in.readBoolean(),
                in.readLong(),
                in.readLong(),
                in.readLong(),
                readString(in, MAX_CODE_BYTES),
                readString(in, MAX_DETAIL_BYTES));
            if (in.read() != -1) {
                throw new IllegalArgumentException("Trailing bytes in preload frame");
            }
            return decoded;
        } catch (EOFException e) {
            throw new IllegalArgumentException("Truncated preload frame", e);
        } catch (IOException e) {
            throw new IllegalArgumentException("Invalid preload frame", e);
        }
    }

    private static void requireType(int type) {
        if (type != SOURCE_PREPARE && type != TARGET_PRELOAD
                && type != CANCEL && type != COMMIT && type != SOURCE_COMMITTED
                && type != SOURCE_RESULT && type != TARGET_RESULT
                && type != CANCEL_RESULT && type != SOURCE_COMMITTED_RESULT) {
            throw new IllegalArgumentException("Unknown preload message type: " + type);
        }
    }

    private static void writeUuid(DataOutputStream out, UUID uuid) throws IOException {
        out.writeLong(uuid.getMostSignificantBits());
        out.writeLong(uuid.getLeastSignificantBits());
    }

    private static UUID readUuid(DataInputStream in) throws IOException {
        return new UUID(in.readLong(), in.readLong());
    }

    private static void writeString(DataOutputStream out, String value, int maxBytes) throws IOException {
        byte[] encoded = value.getBytes(StandardCharsets.UTF_8);
        if (encoded.length > maxBytes) {
            throw new IllegalArgumentException("Protocol string exceeds " + maxBytes + " bytes");
        }
        out.writeShort(encoded.length);
        out.write(encoded);
    }

    private static String readString(DataInputStream in, int maxBytes) throws IOException {
        int length = in.readUnsignedShort();
        if (length > maxBytes) {
            throw new IllegalArgumentException("Protocol string exceeds " + maxBytes + " bytes");
        }
        byte[] encoded = in.readNBytes(length);
        if (encoded.length != length) {
            throw new EOFException("Truncated protocol string");
        }
        return new String(encoded, StandardCharsets.UTF_8);
    }

    private static void requireUtf8Length(String value, int maxBytes, String field) {
        if (value.getBytes(StandardCharsets.UTF_8).length > maxBytes) {
            throw new IllegalArgumentException(field + " exceeds " + maxBytes + " UTF-8 bytes");
        }
    }
}
