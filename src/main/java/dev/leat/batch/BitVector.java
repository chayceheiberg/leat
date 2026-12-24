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
package dev.leat.batch;

import java.util.Arrays;

/**
 * A fixed-size vector of bits packed 64 to a {@code long}.
 *
 * <p>In a {@link Batch}, one bit stands for one row. A set bit means the row is filtered out; a
 * clear bit means it is live. A fresh vector is all clear, so every row starts live.
 */
public final class BitVector {

    private final long[] words;
    private final int capacity;

    /** Creates a vector of {@code capacity} bits, all clear. */
    public BitVector(int capacity) {
        if (capacity < 0) {
            throw new IllegalArgumentException("negative capacity: " + capacity);
        }
        this.capacity = capacity;
        this.words = new long[(capacity + 63) >>> 6];
    }

    /** Returns the number of bits. */
    public int capacity() {
        return capacity;
    }

    /** Returns whether bit {@code i} is set. */
    public boolean get(int i) {
        check(i);
        return (words[i >>> 6] & (1L << i)) != 0;
    }

    /** Sets bit {@code i}. */
    public void set(int i) {
        check(i);
        words[i >>> 6] |= 1L << i;
    }

    /** Sets bit {@code i} to {@code value}. */
    public void set(int i, boolean value) {
        if (value) {
            set(i);
        } else {
            clear(i);
        }
    }

    /** Clears bit {@code i}. */
    public void clear(int i) {
        check(i);
        words[i >>> 6] &= ~(1L << i);
    }

    /** Clears every bit. */
    public void clearAll() {
        Arrays.fill(words, 0L);
    }

    /**
     * Makes this vector's bits equal to {@code other}'s.
     *
     * @throws IllegalArgumentException if the capacities differ
     */
    public void copyFrom(BitVector other) {
        if (other.capacity != capacity) {
            throw new IllegalArgumentException("capacity " + other.capacity + " differs from " + capacity);
        }
        System.arraycopy(other.words, 0, words, 0, words.length);
    }

    /** Returns the number of set bits. */
    public int cardinality() {
        int n = 0;
        for (long w : words) {
            n += Long.bitCount(w);
        }
        return n;
    }

    /** Returns the index of the first clear bit at or after {@code from}, or -1 if there is none. */
    public int nextClear(int from) {
        if (from < 0) {
            throw new IndexOutOfBoundsException("negative index: " + from);
        }
        if (from >= capacity) {
            return -1;
        }
        int w = from >>> 6;
        long inverted = ~words[w] & (-1L << from);
        while (true) {
            if (inverted != 0) {
                int index = (w << 6) + Long.numberOfTrailingZeros(inverted);
                return index < capacity ? index : -1;
            }
            if (++w == words.length) {
                return -1;
            }
            inverted = ~words[w];
        }
    }

    private void check(int i) {
        if (i < 0 || i >= capacity) {
            throw new IndexOutOfBoundsException("bit " + i + " outside [0, " + capacity + ")");
        }
    }
}
