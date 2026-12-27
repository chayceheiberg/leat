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

import dev.leat.batch.Schema;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.reflect.Constructor;
import java.lang.reflect.InaccessibleObjectException;
import java.lang.reflect.RecordComponent;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Builds records of one type from result rows. The match between the record's components and the
 * columns is worked out once, when the mapper is made, and every mismatch is reported then, so a
 * wrong record fails when the handler is registered and not on the first row.
 *
 * <p>Components are matched to columns by name. A component {@code windowStart} matches a column
 * called {@code windowStart} or, if there is none, {@code window_start}. Every component needs a
 * column and every column needs a component. Types must agree exactly: {@code long} or
 * {@code Long} for a {@code LONG} column, {@code int} or {@code Integer} for an {@code INT} column,
 * and so on; an object column goes to a component of its class or a superclass. A column that can
 * be null needs a component that can hold null.
 *
 * @param <T> the record type
 */
final class RecordMapper<T extends Record> {

    /** Reads one column of a row as the value of one component. */
    private interface Reader {
        Object read(Row row);
    }

    private final Class<T> type;
    private final MethodHandle constructor;
    private final Reader[] readers;

    private RecordMapper(Class<T> type, MethodHandle constructor, Reader[] readers) {
        this.type = type;
        this.constructor = constructor;
        this.readers = readers;
    }

    /**
     * Matches {@code type} to the columns of {@code schema}.
     *
     * @param what what the rows are, for messages: "result rows" or "late rows"
     * @throws QueryException {@code E120} if the record and the columns do not match; the message
     *     lists every difference
     * @throws IllegalArgumentException if the record's constructor cannot be called, for example
     *     because the record is in a module that does not open its package
     */
    static <T extends Record> RecordMapper<T> of(Class<T> type, Schema schema, String what) {
        Objects.requireNonNull(type, "type");
        RecordComponent[] components = type.getRecordComponents();
        List<String> problems = new ArrayList<>();
        Reader[] readers = new Reader[components.length];
        boolean[] used = new boolean[schema.size()];
        for (int i = 0; i < components.length; i++) {
            RecordComponent component = components[i];
            int column = columnFor(schema, component.getName());
            if (column < 0) {
                problems.add("component '" + component.getName() + "' has no column");
                continue;
            }
            if (used[column]) {
                problems.add("component '" + component.getName() + "' uses column '" + schema.name(column)
                        + "', which another component uses");
                continue;
            }
            used[column] = true;
            String problem = check(schema, column, component);
            if (problem != null) {
                problems.add(problem);
            } else {
                readers[i] = reader(schema, column, component.getType());
            }
        }
        for (int c = 0; c < used.length; c++) {
            if (!used[c]) {
                problems.add("column '" + schema.name(c) + "' has no component");
            }
        }
        if (!problems.isEmpty()) {
            throw new QueryException("E120", type.getSimpleName() + " does not fit the " + what + " ("
                    + String.join("; ", problems) + "). The " + what + " have columns " + schema);
        }
        return new RecordMapper<>(type, constructor(type, components), readers);
    }

    /** Returns the column named {@code name}, else the one named in snake case, else -1. */
    private static int columnFor(Schema schema, String name) {
        int exact = indexOf(schema, name);
        return exact >= 0 ? exact : indexOf(schema, snakeCase(name));
    }

    private static int indexOf(Schema schema, String name) {
        for (int c = 0; c < schema.size(); c++) {
            if (schema.name(c).equals(name)) {
                return c;
            }
        }
        return -1;
    }

    /** Returns {@code name} with an underscore before each capital: {@code windowStart} becomes {@code window_start}. */
    static String snakeCase(String name) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < name.length(); i++) {
            char ch = name.charAt(i);
            if (Character.isUpperCase(ch)) {
                if (i > 0) {
                    sb.append('_');
                }
                sb.append(Character.toLowerCase(ch));
            } else {
                sb.append(ch);
            }
        }
        return sb.toString();
    }

    /** Returns what is wrong with giving the column to the component, or null if nothing is. */
    private static String check(Schema schema, int column, RecordComponent component) {
        Class<?> t = component.getType();
        String name = component.getName();
        String described = describe(schema, column);
        if (t.isRecord()) {
            return "component '" + name + "' is a record, which result columns cannot be turned into yet";
        }
        boolean fits = switch (schema.type(column)) {
            case LONG -> t == long.class || t == Long.class;
            case INT -> t == int.class || t == Integer.class;
            case DOUBLE -> t == double.class || t == Double.class;
            case BOOLEAN -> t == boolean.class || t == Boolean.class;
            case OBJECT -> !t.isPrimitive() && t.isAssignableFrom(schema.javaType(column));
        };
        if (!fits) {
            return "component '" + name + "' is " + t.getSimpleName() + " but is matched to the " + described;
        }
        if (t.isPrimitive() && schema.isNullable(column)) {
            return "component '" + name + "' is " + t.getSimpleName() + " but " + described
                    + " can be null; declare it as " + boxed(t);
        }
        return null;
    }

    private static String describe(Schema schema, int column) {
        String type = schema.type(column) == dev.leat.batch.ColumnType.OBJECT
                ? schema.javaType(column).getSimpleName() : schema.type(column).toString();
        return type + " column '" + schema.name(column) + "'";
    }

    private static String boxed(Class<?> primitive) {
        return primitive == int.class ? "Integer" : Character.toUpperCase(primitive.getName().charAt(0))
                + primitive.getName().substring(1);
    }

    private static Reader reader(Schema schema, int c, Class<?> t) {
        if (t.isPrimitive()) {
            return switch (schema.type(c)) {
                case LONG -> row -> row.getLong(c);
                case INT -> row -> row.getInt(c);
                case DOUBLE -> row -> row.getDouble(c);
                case BOOLEAN -> row -> row.getBoolean(c);
                case OBJECT -> throw new IllegalStateException("a primitive cannot hold an object column");
            };
        }
        return switch (schema.type(c)) {
            case LONG -> row -> row.isNull(c) ? null : row.getLong(c);
            case INT -> row -> row.isNull(c) ? null : row.getInt(c);
            case DOUBLE -> row -> row.isNull(c) ? null : row.getDouble(c);
            case BOOLEAN -> row -> row.isNull(c) ? null : row.getBoolean(c);
            case OBJECT -> row -> row.getObject(c);
        };
    }

    private static MethodHandle constructor(Class<?> type, RecordComponent[] components) {
        Class<?>[] types = Arrays.stream(components).map(RecordComponent::getType).toArray(Class<?>[]::new);
        try {
            Constructor<?> canonical = type.getDeclaredConstructor(types);
            canonical.setAccessible(true);
            return MethodHandles.lookup().unreflectConstructor(canonical).asSpreader(Object[].class, types.length)
                    .asType(MethodType.methodType(Object.class, Object[].class));
        } catch (InaccessibleObjectException | IllegalAccessException | NoSuchMethodException e) {
            throw new IllegalArgumentException("cannot call the constructor of " + type.getName()
                    + "; make the record public or open its package", e);
        }
    }

    /** Builds a record from the row. Values are copied, so the record may be kept. */
    T map(Row row) {
        Object[] values = new Object[readers.length];
        for (int i = 0; i < values.length; i++) {
            values[i] = readers[i].read(row);
        }
        try {
            return type.cast(constructor.invokeExact(values));
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable e) {
            throw new IllegalStateException(e);
        }
    }
}
