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
package dev.leat.ingest;

import dev.leat.batch.Schema;
import dev.leat.batch.SchemaException;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.InaccessibleObjectException;
import java.lang.reflect.Method;
import java.lang.reflect.RecordComponent;
import java.util.Objects;

/**
 * Writes records into a stream, one row per record, instead of setting columns one at a time.
 *
 * <pre>{@code
 * record Trade(long ts, String symbol, double price, int qty) {}
 * RecordWriter<Trade> trades = engine.writer("trades", Trade.class);
 * trades.append(new Trade(100, "ACME", 10.0, 5));
 * }</pre>
 *
 * <p>The record's columns, from {@link Schema#of(Class)}, must be the stream's. The accessors are
 * looked up once, when the writer is made, so appending does no reflection lookup. Batching,
 * flushing and threads work as for {@link RowWriter}, which this wraps.
 *
 * @param <T> the record type
 */
public final class RecordWriter<T extends Record> {

    /** Copies one component of a record into the row being built. */
    private interface Setter {
        void set(RowWriter rows, Object record) throws Throwable;
    }

    private final RowWriter rows;
    private final Class<T> type;
    private final Setter[] setters;

    private RecordWriter(RowWriter rows, Class<T> type, Setter[] setters) {
        this.rows = rows;
        this.type = type;
        this.setters = setters;
    }

    /**
     * Wraps {@code rows} so it takes records of {@code type}.
     *
     * @throws SchemaException if the record's columns are not the writer's schema
     * @throws IllegalArgumentException if a component cannot be read, for example because the record
     *     is in a module that does not open its package
     */
    public static <T extends Record> RecordWriter<T> of(RowWriter rows, Class<T> type) {
        Objects.requireNonNull(rows, "rows");
        Schema wanted = Schema.of(type);
        if (!wanted.equals(rows.schema())) {
            throw new SchemaException(type.getName() + " has columns " + wanted + ", but the stream has "
                    + rows.schema());
        }
        RecordComponent[] components = type.getRecordComponents();
        Setter[] setters = new Setter[components.length];
        for (int i = 0; i < components.length; i++) {
            setters[i] = setter(i, components[i]);
        }
        return new RecordWriter<>(rows, type, setters);
    }

    private static Setter setter(int column, RecordComponent component) {
        Method accessor = component.getAccessor();
        MethodHandle handle;
        try {
            accessor.setAccessible(true);
            handle = MethodHandles.lookup().unreflect(accessor);
        } catch (InaccessibleObjectException | IllegalAccessException e) {
            throw new IllegalArgumentException("cannot read component '" + component.getName() + "' of "
                    + component.getDeclaringRecord().getName() + "; make the record public or open its package", e);
        }
        Class<?> t = component.getType();
        MethodHandle h = handle.asType(MethodType.methodType(t, Object.class));
        if (t == long.class) {
            return (rows, record) -> rows.setLong(column, (long) h.invokeExact(record));
        } else if (t == int.class) {
            return (rows, record) -> rows.setInt(column, (int) h.invokeExact(record));
        } else if (t == double.class) {
            return (rows, record) -> rows.setDouble(column, (double) h.invokeExact(record));
        } else if (t == boolean.class) {
            return (rows, record) -> rows.setBoolean(column, (boolean) h.invokeExact(record));
        } else if (t == Long.class) {
            return (rows, record) -> {
                Long v = (Long) h.invoke(record);
                if (v == null) {
                    rows.setNull(column);
                } else {
                    rows.setLong(column, v);
                }
            };
        } else if (t == Integer.class) {
            return (rows, record) -> {
                Integer v = (Integer) h.invoke(record);
                if (v == null) {
                    rows.setNull(column);
                } else {
                    rows.setInt(column, v);
                }
            };
        } else if (t == Double.class) {
            return (rows, record) -> {
                Double v = (Double) h.invoke(record);
                if (v == null) {
                    rows.setNull(column);
                } else {
                    rows.setDouble(column, v);
                }
            };
        } else if (t == Boolean.class) {
            return (rows, record) -> {
                Boolean v = (Boolean) h.invoke(record);
                if (v == null) {
                    rows.setNull(column);
                } else {
                    rows.setBoolean(column, v);
                }
            };
        }
        return (rows, record) -> rows.setObject(column, h.invoke(record));
    }

    /**
     * Adds one row with the record's values.
     *
     * @throws NullPointerException if {@code record} is null
     */
    public void append(T record) {
        Objects.requireNonNull(record, "record");
        try {
            for (Setter setter : setters) {
                setter.set(rows, record);
            }
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable e) {
            throw new IllegalStateException("reading " + type.getName() + " failed", e);
        }
        rows.append();
    }

    /** Adds a source watermark, as {@link RowWriter#watermark(long)} does. */
    public void watermark(long time) {
        rows.watermark(time);
    }
}
