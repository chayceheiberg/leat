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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class BitVectorTest {

    @Test
    void startsAllClear() {
        BitVector v = new BitVector(100);
        assertEquals(0, v.cardinality());
        assertFalse(v.get(0));
        assertFalse(v.get(99));
    }

    @Test
    void setClearAndCardinalityAcrossWords() {
        BitVector v = new BitVector(130);
        v.set(0);
        v.set(63);
        v.set(64);
        v.set(129);
        assertEquals(4, v.cardinality());
        assertTrue(v.get(63));
        assertTrue(v.get(64));
        v.clear(63);
        assertFalse(v.get(63));
        assertEquals(3, v.cardinality());
        v.clearAll();
        assertEquals(0, v.cardinality());
    }

    @Test
    void nextClearSkipsSetBitsAndWholeWords() {
        BitVector v = new BitVector(200);
        for (int i = 0; i < 130; i++) {
            v.set(i);
        }
        assertEquals(130, v.nextClear(0));
        assertEquals(130, v.nextClear(64));
        assertEquals(150, v.nextClear(150));
    }

    @Test
    void nextClearReturnsMinusOneWhenFullOrPastEnd() {
        BitVector v = new BitVector(70);
        for (int i = 0; i < 70; i++) {
            v.set(i);
        }
        assertEquals(-1, v.nextClear(0));
        assertEquals(-1, v.nextClear(70));
        assertEquals(-1, v.nextClear(500));
    }

    @Test
    void nextClearIgnoresPaddingBitsPastCapacity() {
        BitVector v = new BitVector(65);
        v.set(64);
        // Bits 65..127 exist in the backing word but are not part of the vector.
        assertEquals(1, v.nextClear(1));
        for (int i = 0; i < 64; i++) {
            v.set(i);
        }
        assertEquals(-1, v.nextClear(0));
    }

    @Test
    void copyFromMakesBitsEqualAndRejectsDifferentCapacity() {
        BitVector source = new BitVector(70);
        source.set(3);
        source.set(69);
        BitVector target = new BitVector(70);
        target.set(10);

        target.copyFrom(source);

        assertTrue(target.get(3));
        assertTrue(target.get(69));
        assertFalse(target.get(10));
        assertThrows(IllegalArgumentException.class, () -> target.copyFrom(new BitVector(71)));
    }

    @Test
    void rejectsOutOfRangeIndexes() {
        BitVector v = new BitVector(10);
        assertThrows(IndexOutOfBoundsException.class, () -> v.get(10));
        assertThrows(IndexOutOfBoundsException.class, () -> v.set(-1));
        assertThrows(IndexOutOfBoundsException.class, () -> v.nextClear(-1));
    }
}
