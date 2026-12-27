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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class ValuesTest {

    enum Color { RED, GREEN }

    private static byte[] bytesOf(Object value) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        Values.write(new DataOutputStream(bytes), value);
        return bytes.toByteArray();
    }

    private static Object readBack(byte[] bytes) throws IOException {
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(bytes));
        Object value = Values.read(in);
        assertEquals(0, in.available(), "the whole encoding is read");
        return value;
    }

    private static Object roundTrip(Object value) throws IOException {
        return readBack(bytesOf(value));
    }

    @Test
    void everySupportedTypeComesBackEqualAndOfTheSameClass() throws IOException {
        List<Object> values = List.of(0L, Long.MIN_VALUE, Long.MAX_VALUE, -1, Integer.MIN_VALUE, 1.5, -0.0, Double.MAX_VALUE,
                true, false, "", "plain", "caf\u00e9 \u4e2d\u6587 \ud83d\ude00", Instant.EPOCH, Instant.MIN, Instant.MAX,
                Instant.ofEpochSecond(-5, 999_999_999), Duration.ZERO, Duration.ofSeconds(-3, -1), Duration.ofDays(400),
                LocalDate.MIN, LocalDate.MAX, LocalDate.of(2026, 12, 27), LocalDateTime.MIN, LocalDateTime.MAX,
                LocalDateTime.of(2026, 12, 27, 23, 59, 59, 999_999_999), new UUID(0, 0), new UUID(-1L, Long.MIN_VALUE),
                BigDecimal.ZERO, new BigDecimal("1.10"), new BigDecimal("1.1"), new BigDecimal("-12345678901234567890.123"),
                new BigDecimal("1E+10"), BigInteger.ZERO, BigInteger.valueOf(-1), BigInteger.TWO.pow(200).negate(),
                Color.RED, Color.GREEN);
        for (Object value : values) {
            Object back = roundTrip(value);
            assertEquals(value, back, String.valueOf(value));
            assertEquals(value.getClass(), back.getClass(), String.valueOf(value));
        }
    }

    @Test
    void aBigDecimalKeepsItsScaleSoOneAndOnePointZeroStayDifferent() throws IOException {
        assertEquals(2, ((BigDecimal) roundTrip(new BigDecimal("1.10"))).scale());
        assertEquals(1, ((BigDecimal) roundTrip(new BigDecimal("1.1"))).scale());
    }

    @Test
    void nullComesBackNull() throws IOException {
        assertNull(roundTrip(null));
    }

    @Test
    void doublesKeepEveryBitIncludingNotANumberAndNegativeZero() throws IOException {
        assertEquals(Double.doubleToRawLongBits(-0.0), Double.doubleToRawLongBits((Double) roundTrip(-0.0)));
        long oddNaN = 0x7ff8000000001234L;
        double nan = Double.longBitsToDouble(oddNaN);
        assertEquals(oddNaN, Double.doubleToRawLongBits((Double) roundTrip(nan)));
        assertTrue(Double.isNaN((Double) roundTrip(Double.NaN)));
    }

    @Test
    void byteArraysComeBackWithTheSameContent() throws IOException {
        assertArrayEquals(new byte[] {}, (byte[]) roundTrip(new byte[] {}));
        assertArrayEquals(new byte[] {-128, 0, 127}, (byte[]) roundTrip(new byte[] {-128, 0, 127}));
    }

    @Test
    void aStringLongerThanWhatWriteUtfAllowsStillWorks() throws IOException {
        String big = "x".repeat(200_000) + "\u00e9";
        assertEquals(big, roundTrip(big));
        byte[] large = new byte[300_000];
        large[299_999] = 7;
        assertArrayEquals(large, (byte[]) roundTrip(large));
    }

    @Test
    void anUnsupportedClassIsRefusedAndNamed() {
        for (Object value : List.of(new ArrayList<String>(), new Object(), (short) 1, 'c', 1.5f, (byte) 1, new int[0])) {
            ValueException e = assertThrows(ValueException.class, () -> bytesOf(value), String.valueOf(value.getClass()));
            assertTrue(e.getMessage().contains(value.getClass().getName()), e.getMessage());
            assertFalse(e.isMismatch());
        }
    }

    private static byte[] enumBytes(String className, String constant) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeByte(13);
        Values.writeString(out, className);
        Values.writeString(out, constant);
        return bytes.toByteArray();
    }

    @Test
    void anEnumThatChangedIsAMismatchNotDamage() throws IOException {
        ValueException gone = assertThrows(ValueException.class,
                () -> readBack(enumBytes("dev.leat.NoSuchEnum", "A")));
        assertTrue(gone.isMismatch());
        ValueException constant = assertThrows(ValueException.class,
                () -> readBack(enumBytes(Color.class.getName(), "PURPLE")));
        assertTrue(constant.isMismatch());
        assertTrue(constant.getMessage().contains("PURPLE"), constant.getMessage());
        ValueException notEnum = assertThrows(ValueException.class,
                () -> readBack(enumBytes("java.lang.String", "A")));
        assertTrue(notEnum.isMismatch());
        assertEquals(Color.GREEN, readBack(enumBytes(Color.class.getName(), "GREEN")));
    }

    @Test
    void anUnknownTagIsDamage() {
        ValueException e = assertThrows(ValueException.class, () -> readBack(new byte[] {99}));
        assertFalse(e.isMismatch());
        assertTrue(e.getMessage().contains("99"), e.getMessage());
    }

    @Test
    void everyTruncationOfEveryEncodingFailsCleanly() throws IOException {
        List<Object> values = List.of(5L, "hello", Instant.EPOCH, new BigDecimal("12.5"), Color.RED, new byte[] {1, 2, 3},
                new UUID(1, 2), LocalDateTime.of(2026, 1, 1, 1, 1));
        for (Object value : values) {
            byte[] full = bytesOf(value);
            for (int cut = 0; cut < full.length; cut++) {
                byte[] part = java.util.Arrays.copyOf(full, cut);
                assertThrows(IOException.class, () -> readBack(part), value + " cut at " + cut);
            }
        }
    }

    @Test
    void aDamagedLengthCannotMakeTheReaderAllocateWhatTheDataDoesNotHold() throws IOException {
        byte[] bytes = bytesOf("abc");
        // Tag, then the length: claim two gigabytes where three bytes follow.
        bytes[1] = 0x7f;
        bytes[2] = (byte) 0xff;
        bytes[3] = (byte) 0xff;
        bytes[4] = (byte) 0xff;
        assertThrows(EOFException.class, () -> readBack(bytes));
        bytes[1] = (byte) 0xff;
        assertThrows(ValueException.class, () -> readBack(bytes));
    }

    @Test
    void aSavedDateOutsideTheSupportedRangeIsDamage() throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeByte(6);
        out.writeLong(Long.MAX_VALUE);
        out.writeInt(0);
        ValueException e = assertThrows(ValueException.class, () -> readBack(bytes.toByteArray()));
        assertFalse(e.isMismatch());
    }
}
