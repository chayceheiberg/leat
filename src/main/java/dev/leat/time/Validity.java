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
package dev.leat.time;

/**
 * The half-open interval {@code [start, end)} during which an event's payload is valid.
 *
 * <p>Times are plain {@code long} ticks whose unit is chosen by the application. An event
 * whose end is {@link #FOREVER} has no known end yet.
 *
 * @param start first tick at which the payload is valid (inclusive)
 * @param end first tick at which the payload is no longer valid (exclusive)
 */
public record Validity(long start, long end) {

    /** Sentinel end time meaning "still valid, end not yet known". */
    public static final long FOREVER = Long.MAX_VALUE;

    /** Creates an interval, requiring {@code start < end}. */
    public Validity {
        if (start >= end) {
            throw new IllegalArgumentException("empty or inverted interval: [" + start + ", " + end + ")");
        }
    }

    /** Returns an interval of one tick starting at {@code time}. */
    public static Validity point(long time) {
        return new Validity(time, time + 1);
    }

    /** Returns an interval starting at {@code start} with no known end. */
    public static Validity openEnded(long start) {
        return new Validity(start, FOREVER);
    }

    /** Returns true if {@code time} lies within this interval. */
    public boolean contains(long time) {
        return start <= time && time < end;
    }

    /** Returns true if the two intervals share at least one tick. */
    public boolean overlaps(Validity other) {
        return start < other.end && other.start < end;
    }

    /** Returns true if the end is not yet known. */
    public boolean isOpenEnded() {
        return end == FOREVER;
    }

    /** Returns the shared part of two intervals, or null if they do not overlap. */
    public Validity intersect(Validity other) {
        return overlaps(other) ? new Validity(Math.max(start, other.start), Math.min(end, other.end)) : null;
    }
}
