/*
 * Copyright 2026 The Leat Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package dev.leat.internal.checkpoint;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.UUID;

/**
 * Writes and reads single values with a one-byte type tag. Only the types listed in
 * {@code docs/checkpointing.md} are supported; each has one fixed encoding.
 */
public final class Values {

    private static final int NULL = 0;
    private static final int LONG = 1;
    private static final int INTEGER = 2;
    private static final int DOUBLE = 3;
    private static final int BOOLEAN = 4;
    private static final int STRING = 5;
    private static final int INSTANT = 6;
    private static final int DURATION = 7;
    private static final int LOCAL_DATE = 8;
    private static final int LOCAL_DATE_TIME = 9;
    private static final int UUID_TAG = 10;
    private static final int BIG_DECIMAL = 11;
    private static final int BIG_INTEGER = 12;
    private static final int ENUM = 13;
    private static final int BYTES = 14;

    private Values() {}

    /**
     * Writes {@code value}, which may be null.
     *
     * @throws ValueException if the value's class is not supported
     */
    public static void write(DataOutput out, Object value) throws IOException {
        switch (value) {
            case null -> out.writeByte(NULL);
            case Long v -> {
                out.writeByte(LONG);
                out.writeLong(v);
            }
            case Integer v -> {
                out.writeByte(INTEGER);
                out.writeInt(v);
            }
            case Double v -> {
                out.writeByte(DOUBLE);
                out.writeLong(Double.doubleToRawLongBits(v));
            }
            case Boolean v -> {
                out.writeByte(BOOLEAN);
                out.writeBoolean(v);
            }
            case String v -> {
                out.writeByte(STRING);
                writeString(out, v);
            }
            case Instant v -> {
                out.writeByte(INSTANT);
                out.writeLong(v.getEpochSecond());
                out.writeInt(v.getNano());
            }
            case Duration v -> {
                out.writeByte(DURATION);
                out.writeLong(v.getSeconds());
                out.writeInt(v.getNano());
            }
            case LocalDate v -> {
                out.writeByte(LOCAL_DATE);
                out.writeLong(v.toEpochDay());
            }
            case LocalDateTime v -> {
                out.writeByte(LOCAL_DATE_TIME);
                out.writeLong(v.toLocalDate().toEpochDay());
                out.writeLong(v.toLocalTime().toNanoOfDay());
            }
            case UUID v -> {
                out.writeByte(UUID_TAG);
                out.writeLong(v.getMostSignificantBits());
                out.writeLong(v.getLeastSignificantBits());
            }
            case BigDecimal v -> {
                out.writeByte(BIG_DECIMAL);
                writeBytes(out, v.unscaledValue().toByteArray());
                out.writeInt(v.scale());
            }
            case BigInteger v -> {
                out.writeByte(BIG_INTEGER);
                writeBytes(out, v.toByteArray());
            }
            case Enum<?> v -> {
                out.writeByte(ENUM);
                writeString(out, v.getDeclaringClass().getName());
                writeString(out, v.name());
            }
            case byte[] v -> {
                out.writeByte(BYTES);
                writeBytes(out, v);
            }
            default -> throw new ValueException("a value of class " + value.getClass().getName()
                    + " cannot be saved in a checkpoint", false);
        }
    }

    /**
     * Reads a value written by {@link #write}.
     *
     * @throws ValueException if the tag is unknown or the value cannot be rebuilt
     */
    public static Object read(DataInput in) throws IOException {
        int tag = in.readUnsignedByte();
        return switch (tag) {
            case NULL -> null;
            case LONG -> in.readLong();
            case INTEGER -> in.readInt();
            case DOUBLE -> Double.longBitsToDouble(in.readLong());
            case BOOLEAN -> in.readBoolean();
            case STRING -> readString(in);
            case INSTANT -> checked(() -> Instant.ofEpochSecond(in.readLong(), in.readInt()));
            case DURATION -> checked(() -> Duration.ofSeconds(in.readLong(), in.readInt()));
            case LOCAL_DATE -> checked(() -> LocalDate.ofEpochDay(in.readLong()));
            case LOCAL_DATE_TIME -> checked(() -> LocalDateTime.of(LocalDate.ofEpochDay(in.readLong()),
                    LocalTime.ofNanoOfDay(in.readLong())));
            case UUID_TAG -> new UUID(in.readLong(), in.readLong());
            case BIG_DECIMAL -> new BigDecimal(new BigInteger(readBytes(in)), in.readInt());
            case BIG_INTEGER -> new BigInteger(readBytes(in));
            case ENUM -> readEnum(readString(in), readString(in));
            case BYTES -> readBytes(in);
            default -> throw new ValueException("unknown value tag " + tag, false);
        };
    }

    /** Writes a string of any length. */
    public static void writeString(DataOutput out, String value) throws IOException {
        writeBytes(out, value.getBytes(StandardCharsets.UTF_8));
    }

    /** Reads a string written by {@link #writeString}. */
    public static String readString(DataInput in) throws IOException {
        return new String(readBytes(in), StandardCharsets.UTF_8);
    }

    private static void writeBytes(DataOutput out, byte[] bytes) throws IOException {
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static byte[] readBytes(DataInput in) throws IOException {
        int length = in.readInt();
        if (length < 0) {
            throw new ValueException("negative length " + length, false);
        }
        // Read in pieces, so a damaged length cannot make us allocate gigabytes before failing.
        byte[] bytes = new byte[Math.min(length, 1 << 16)];
        if (length <= bytes.length) {
            in.readFully(bytes);
            return bytes;
        }
        java.io.ByteArrayOutputStream all = new java.io.ByteArrayOutputStream();
        int left = length;
        while (left > 0) {
            int n = Math.min(left, bytes.length);
            in.readFully(bytes, 0, n);
            all.write(bytes, 0, n);
            left -= n;
        }
        return all.toByteArray();
    }

    private static Object readEnum(String className, String constant) throws ValueException {
        ClassLoader loader = Thread.currentThread().getContextClassLoader();
        try {
            Class<?> type = Class.forName(className, false, loader != null ? loader : Values.class.getClassLoader());
            if (!type.isEnum()) {
                throw new ValueException(className + " is no longer an enum", true);
            }
            @SuppressWarnings({"unchecked", "rawtypes"})
            Object value = Enum.valueOf((Class) type, constant);
            return value;
        } catch (ClassNotFoundException e) {
            throw new ValueException("enum " + className + " no longer exists", true);
        } catch (IllegalArgumentException e) {
            throw new ValueException("enum " + className + " has no constant " + constant + " any more", true);
        }
    }

    private interface Reading<T> {
        T read() throws IOException;
    }

    /** Turns the date and time library's range errors, which damaged data can cause, into a ValueException. */
    private static <T> T checked(Reading<T> reading) throws IOException {
        try {
            return reading.read();
        } catch (java.time.DateTimeException e) {
            throw new ValueException("a saved date or time is out of range", false);
        }
    }
}
