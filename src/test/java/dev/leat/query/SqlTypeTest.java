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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.leat.batch.ColumnType;
import dev.leat.batch.Schema;
import org.junit.jupiter.api.Test;

class SqlTypeTest {

    @Test
    void storageMapsEveryTypeToAColumnType() {
        assertEquals(ColumnType.BOOLEAN, SqlType.BOOLEAN.storage());
        assertEquals(ColumnType.INT, SqlType.INT.storage());
        assertEquals(ColumnType.LONG, SqlType.LONG.storage());
        assertEquals(ColumnType.LONG, SqlType.TIMESTAMP.storage());
        assertEquals(ColumnType.LONG, SqlType.INTERVAL.storage());
        assertEquals(ColumnType.DOUBLE, SqlType.DOUBLE.storage());
        assertEquals(ColumnType.OBJECT, SqlType.STRING.storage());
        assertEquals(ColumnType.OBJECT, SqlType.OBJECT.storage());
        assertThrows(IllegalStateException.class, SqlType.NULL::storage);
    }

    @Test
    void numericAndIntegralAreDifferentSets() {
        for (SqlType t : SqlType.values()) {
            assertEquals(t == SqlType.INT || t == SqlType.LONG || t == SqlType.DOUBLE, t.isNumeric(), "numeric " + t);
            assertEquals(t == SqlType.INT || t == SqlType.LONG || t == SqlType.TIMESTAMP || t == SqlType.INTERVAL,
                    t.isIntegral(), "integral " + t);
        }
        assertFalse(SqlType.DOUBLE.isIntegral());
        assertTrue(SqlType.TIMESTAMP.isIntegral());
    }

    @Test
    void widenPicksTheWiderNumber() {
        assertEquals(SqlType.INT, SqlType.widen(SqlType.INT, SqlType.INT));
        assertEquals(SqlType.LONG, SqlType.widen(SqlType.INT, SqlType.LONG));
        assertEquals(SqlType.LONG, SqlType.widen(SqlType.LONG, SqlType.INT));
        assertEquals(SqlType.LONG, SqlType.widen(SqlType.LONG, SqlType.LONG));
        assertEquals(SqlType.DOUBLE, SqlType.widen(SqlType.LONG, SqlType.DOUBLE));
        assertEquals(SqlType.DOUBLE, SqlType.widen(SqlType.DOUBLE, SqlType.INT));
        assertEquals(SqlType.DOUBLE, SqlType.widen(SqlType.DOUBLE, SqlType.DOUBLE));
    }

    @Test
    void ofColumnTellsStringsFromOtherObjects() {
        Schema s = Schema.builder().addBoolean("b").addInt("i").addLong("l").addDouble("d")
                .addObject("s", String.class).addObject("o", Object.class).build();
        assertEquals(SqlType.BOOLEAN, SqlType.ofColumn(s, 0));
        assertEquals(SqlType.INT, SqlType.ofColumn(s, 1));
        assertEquals(SqlType.LONG, SqlType.ofColumn(s, 2));
        assertEquals(SqlType.DOUBLE, SqlType.ofColumn(s, 3));
        assertEquals(SqlType.STRING, SqlType.ofColumn(s, 4));
        assertEquals(SqlType.OBJECT, SqlType.ofColumn(s, 5));
    }
}
