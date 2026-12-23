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

package dev.leat.internal.sql;

import java.math.BigInteger;

/**
 * A duration literal such as {@code 10s}, kept as written.
 *
 * @param amount the integer part, not negative
 * @param unit the unit letter
 */
public record DurationLiteral(long amount, DurationUnit unit) implements Expr {

    /** Checks that the amount is not negative and the unit is present. */
    public DurationLiteral {
        if (amount < 0) {
            throw new IllegalArgumentException("negative duration: " + amount);
        }
        java.util.Objects.requireNonNull(unit, "unit");
    }

    /** Returns the length in milliseconds, exact, as a big integer so that it cannot overflow. */
    public BigInteger toMillis() {
        return BigInteger.valueOf(amount).multiply(BigInteger.valueOf(unit.millis()));
    }

    @Override
    public String toString() {
        return amount + unit.suffix();
    }
}
