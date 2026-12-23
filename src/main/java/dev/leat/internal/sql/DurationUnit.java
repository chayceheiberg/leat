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

/**
 * A unit of a duration literal. The unit is kept in the syntax tree and converted to ticks only
 * when a stream's tick unit is known.
 */
public enum DurationUnit {
    /** {@code ms}. */
    MILLISECONDS("ms", 1L),
    /** {@code s}. */
    SECONDS("s", 1_000L),
    /** {@code m}, always minutes. */
    MINUTES("m", 60_000L),
    /** {@code h}. */
    HOURS("h", 3_600_000L),
    /** {@code d}. */
    DAYS("d", 86_400_000L);

    private final String suffix;
    private final long millis;

    DurationUnit(String suffix, long millis) {
        this.suffix = suffix;
        this.millis = millis;
    }

    /** Returns the source text of the unit, such as {@code ms}. */
    public String suffix() {
        return suffix;
    }

    /** Returns the length of one unit in milliseconds. */
    public long millis() {
        return millis;
    }

    /** Returns the unit written as {@code suffix}, or {@code null} if there is none. */
    static DurationUnit ofSuffix(String suffix) {
        for (DurationUnit u : values()) {
            if (u.suffix.equals(suffix)) {
                return u;
            }
        }
        return null;
    }
}
