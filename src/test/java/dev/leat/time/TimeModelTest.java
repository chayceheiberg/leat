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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class TimeModelTest {

    @Test
    void rejectsEmptyAndInvertedIntervals() {
        assertThrows(IllegalArgumentException.class, () -> new Validity(5, 5));
        assertThrows(IllegalArgumentException.class, () -> new Validity(6, 5));
    }

    @Test
    void containsIsHalfOpen() {
        Validity v = new Validity(10, 20);
        assertTrue(v.contains(10));
        assertTrue(v.contains(19));
        assertFalse(v.contains(20));
        assertFalse(v.contains(9));
    }

    @Test
    void adjacentIntervalsDoNotOverlap() {
        assertFalse(new Validity(0, 10).overlaps(new Validity(10, 20)));
        assertTrue(new Validity(0, 11).overlaps(new Validity(10, 20)));
    }

    @Test
    void intersectReturnsSharedPartOrNull() {
        assertEquals(new Validity(10, 15), new Validity(0, 15).intersect(new Validity(10, 20)));
        assertNull(new Validity(0, 10).intersect(new Validity(10, 20)));
    }

    @Test
    void pointAndOpenEnded() {
        assertEquals(new Validity(7, 8), Validity.point(7));
        assertTrue(Validity.openEnded(7).isOpenEnded());
        assertTrue(Validity.openEnded(7).contains(Long.MAX_VALUE - 1));
    }

    @Test
    void punctuationDetectsLateEvents() {
        Punctuation p = new Punctuation(100);
        assertTrue(p.isViolatedBy(99));
        assertFalse(p.isViolatedBy(100));
        assertEquals(new Punctuation(150), p.max(new Punctuation(150)));
        assertEquals(p, p.max(new Punctuation(50)));
    }
}
