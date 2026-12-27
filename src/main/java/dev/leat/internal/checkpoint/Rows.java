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

import dev.leat.batch.Batch;
import dev.leat.batch.Column;
import dev.leat.batch.Schema;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/** Writes and reads the payload of one batch row, column by column. */
public final class Rows {

    private Rows() {}

    /**
     * Writes the payload of {@code row}. A column that may be null is written with a null flag first.
     *
     * @throws ValueException naming the column if an {@code OBJECT} value is not supported
     */
    public static void write(DataOutput out, Batch batch, int row) throws IOException {
        Schema schema = batch.schema();
        for (int c = 0; c < schema.size(); c++) {
            Column column = batch.column(c);
            if (column.isNullable()) {
                boolean isNull = column.isNull(row);
                out.writeBoolean(isNull);
                if (isNull) {
                    continue;
                }
            }
            switch (schema.type(c)) {
                case LONG -> out.writeLong(batch.longColumn(c).values()[row]);
                case INT -> out.writeInt(batch.intColumn(c).values()[row]);
                case DOUBLE -> out.writeLong(Double.doubleToRawLongBits(batch.doubleColumn(c).values()[row]));
                case BOOLEAN -> out.writeBoolean(batch.booleanColumn(c).values()[row]);
                case OBJECT -> {
                    try {
                        Values.write(out, batch.objectColumn(c).values()[row]);
                    } catch (ValueException e) {
                        throw new ValueException("column '" + schema.name(c) + "': " + e.getMessage(), false);
                    }
                }
            }
        }
    }

    /** Reads a payload written by {@link #write} into {@code row} of {@code batch}. */
    public static void read(DataInput in, Batch batch, int row) throws IOException {
        Schema schema = batch.schema();
        for (int c = 0; c < schema.size(); c++) {
            Column column = batch.column(c);
            if (column.isNullable()) {
                boolean isNull = in.readBoolean();
                column.nulls().set(row, isNull);
                if (isNull) {
                    continue;
                }
            }
            switch (schema.type(c)) {
                case LONG -> batch.longColumn(c).values()[row] = in.readLong();
                case INT -> batch.intColumn(c).values()[row] = in.readInt();
                case DOUBLE -> batch.doubleColumn(c).values()[row] = Double.longBitsToDouble(in.readLong());
                case BOOLEAN -> batch.booleanColumn(c).values()[row] = in.readBoolean();
                case OBJECT -> batch.objectColumn(c).values()[row] = Values.read(in);
            }
        }
    }
}
