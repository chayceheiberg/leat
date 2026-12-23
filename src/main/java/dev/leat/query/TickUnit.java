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
package dev.leat.query;

import dev.leat.internal.sql.DurationLiteral;
import java.math.BigInteger;
import java.util.OptionalLong;

/**
 * What one tick of a stream's time stands for. It is used only to turn duration literals such as
 * {@code 10s} into a number of ticks; the engine never reads a clock.
 */
public enum TickUnit {
    NANOSECONDS(1L),
    MICROSECONDS(1_000L),
    MILLISECONDS(1_000_000L),
    SECONDS(1_000_000_000L),
    MINUTES(60_000_000_000L),
    HOURS(3_600_000_000_000L),
    DAYS(86_400_000_000_000L);

    private static final BigInteger NANOS_PER_MILLI = BigInteger.valueOf(1_000_000L);

    private final BigInteger nanosPerTick;

    TickUnit(long nanosPerTick) {
        this.nanosPerTick = BigInteger.valueOf(nanosPerTick);
    }

    /**
     * Returns the number of ticks in {@code duration}, or empty if it is not a whole number of ticks
     * or does not fit in a {@code long}. For example {@code 1500ms} is 1500 ticks of milliseconds,
     * but half a tick of seconds.
     */
    OptionalLong ticksIn(DurationLiteral duration) {
        BigInteger nanos = duration.toMillis().multiply(NANOS_PER_MILLI);
        BigInteger[] qr = nanos.divideAndRemainder(nanosPerTick);
        if (qr[1].signum() != 0 || qr[0].bitLength() > 63) {
            return OptionalLong.empty();
        }
        return OptionalLong.of(qr[0].longValueExact());
    }
}
