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

import java.lang.reflect.RecordComponent;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * The ordered, named, typed payload fields of a stream.
 *
 * <p>A schema is immutable and shared: every batch of a stream refers to the same instance. It
 * describes the payload only; the time columns and the row bit vector are in every batch.
 */
public final class Schema {

    private final String[] names;
    private final ColumnType[] types;
    private final Class<?>[] javaTypes;
    private final boolean[] nullable;
    private final Map<String, Integer> indexByName;

    private Schema(List<String> names, List<ColumnType> types, List<Class<?>> javaTypes, List<Boolean> nullable) {
        this.names = names.toArray(new String[0]);
        this.types = types.toArray(new ColumnType[0]);
        this.javaTypes = javaTypes.toArray(new Class<?>[0]);
        this.nullable = new boolean[nullable.size()];
        for (int i = 0; i < this.nullable.length; i++) {
            this.nullable[i] = nullable.get(i);
        }
        this.indexByName = new HashMap<>();
        for (int i = 0; i < this.names.length; i++) {
            indexByName.put(this.names[i], i);
        }
    }

    /** Returns a new builder. */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Derives a schema from a record: one column per component, in order, named after it.
     *
     * <pre>{@code
     * record Trade(long ts, String symbol, double price, int qty) {}
     * Schema schema = Schema.of(Trade.class);
     * }</pre>
     *
     * <p>{@code long}, {@code int}, {@code double} and {@code boolean} components become columns of
     * those types, which cannot hold nulls. The boxed types {@code Long}, {@code Integer},
     * {@code Double} and {@code Boolean} become nullable columns of the same types, and a
     * {@code String} becomes a nullable {@code OBJECT} column. Mark a boxed type or a {@code String}
     * {@link NonNull} to make its column not nullable. Any other reference type becomes a nullable
     * {@code OBJECT} column of that class. {@code short}, {@code byte}, {@code char}, {@code float}
     * and their boxed forms have no column type; widen them in the record instead.
     *
     * <p>A component whose type is itself a record is flattened: its components become columns of
     * their own, named with the path, depth first and at any depth.
     *
     * <pre>{@code
     * record Venue(String name, String country) {}
     * record Trade(long ts, Venue venue, double price) {}
     * // columns: ts, venue.name, venue.country, price
     * }</pre>
     *
     * <p>A nested record may be null, and then all of its columns are null. So every column under a
     * record is nullable, whatever its type or {@link NonNull}, unless the record component is
     * itself marked {@link NonNull}, which says it is always present and leaves its columns with
     * their own nullability. Only a component declared as a record is flattened: a
     * {@code List<Venue>} stays one {@code OBJECT} column.
     *
     * @throws IllegalArgumentException if {@code type} is null or not a record
     * @throws SchemaException if the record, or one nested in it, has no components, contains
     *     itself, has a component of an unsupported type, or has a component of some other class
     *     marked {@link NonNull}. The message names the path of the component.
     */
    public static Schema of(Class<? extends Record> type) {
        if (type == null || !type.isRecord()) {
            throw new IllegalArgumentException("a record class is required, not " + type);
        }
        if (type.getRecordComponents().length == 0) {
            throw new SchemaException(type.getName() + " has no components, so it has no columns");
        }
        Builder b = builder();
        flatten(b, type, type, "", false, new ArrayList<>());
        return b.build();
    }

    /**
     * Adds the columns of {@code type} to {@code b}. A component that is itself a record is entered,
     * so its components become columns named with the path, such as {@code venue.name}.
     *
     * @param root the record {@link #of} was called with, for error messages
     * @param prefix the path so far, with a trailing dot, or empty at the top
     * @param underNullable whether a record above this one may be null, which makes every column
     *     below it nullable
     * @param open the records being entered, outermost first, to detect a record that contains itself
     */
    private static void flatten(Builder b, Class<?> root, Class<?> type, String prefix, boolean underNullable,
            List<Class<?>> open) {
        open.add(type);
        for (RecordComponent c : type.getRecordComponents()) {
            Class<?> t = c.getType();
            String path = prefix + c.getName();
            boolean nonNull = c.isAnnotationPresent(NonNull.class);
            // A column is nullable if a record above it can be null, or if it is a nullable kind
            // of column that was not marked @NonNull.
            boolean nullable = underNullable || !nonNull;
            if (t.isRecord()) {
                if (open.contains(t)) {
                    throw new SchemaException(unsupported(root, path, t,
                            "refers to a record that contains it, so it cannot be turned into columns"));
                }
                if (t.getRecordComponents().length == 0) {
                    throw new SchemaException(unsupported(root, path, t, "has no components, so it has no columns"));
                }
                flatten(b, root, t, path + ".", nullable, open);
            } else if (t == long.class) {
                b.addLong(path, underNullable);
            } else if (t == int.class) {
                b.addInt(path, underNullable);
            } else if (t == double.class) {
                b.addDouble(path, underNullable);
            } else if (t == boolean.class) {
                b.addBoolean(path, underNullable);
            } else if (t.isPrimitive()) {
                throw new SchemaException(unsupported(root, path, t, "has no column type; use long, int or double"));
            } else if (t == Long.class) {
                b.addLong(path, nullable);
            } else if (t == Integer.class) {
                b.addInt(path, nullable);
            } else if (t == Double.class) {
                b.addDouble(path, nullable);
            } else if (t == Boolean.class) {
                b.addBoolean(path, nullable);
            } else if (BOXED.contains(t)) {
                throw new SchemaException(unsupported(root, path, t, "has no column type; use Long, Integer or Double"));
            } else if (t == String.class) {
                b.addObject(path, t, nullable);
            } else if (nonNull) {
                throw new SchemaException(unsupported(root, path, t, "has no default value, so it cannot be @NonNull"));
            } else {
                b.addObject(path, t, true);
            }
        }
        open.remove(open.size() - 1);
    }

    private static final java.util.Set<Class<?>> BOXED = java.util.Set.of(Short.class, Byte.class, Character.class,
            Float.class);

    private static String unsupported(Class<?> root, String path, Class<?> type, String why) {
        return "component '" + path + "' of " + root.getName() + " (" + type.getSimpleName() + ") " + why;
    }

    /** Returns the number of fields. */
    public int size() {
        return names.length;
    }

    /** Returns the name of field {@code i}. */
    public String name(int i) {
        return names[i];
    }

    /** Returns the storage type of field {@code i}. */
    public ColumnType type(int i) {
        return types[i];
    }

    /** Returns whether field {@code i} can hold nulls. */
    public boolean isNullable(int i) {
        return nullable[i];
    }

    /** Returns the Java type of field {@code i}: a primitive class, or the declared class for objects. */
    public Class<?> javaType(int i) {
        return javaTypes[i];
    }

    /**
     * Returns the position of the named field.
     *
     * @throws SchemaException if there is no such field
     */
    public int indexOf(String name) {
        Integer index = indexByName.get(name);
        if (index == null) {
            throw new SchemaException("no field named '" + name + "' in " + this);
        }
        return index;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof Schema other
                && Arrays.equals(names, other.names)
                && Arrays.equals(types, other.types)
                && Arrays.equals(javaTypes, other.javaTypes)
                && Arrays.equals(nullable, other.nullable);
    }

    @Override
    public int hashCode() {
        return 31 * (31 * (31 * Arrays.hashCode(names) + Arrays.hashCode(types)) + Arrays.hashCode(javaTypes))
                + Arrays.hashCode(nullable);
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder("Schema(");
        for (int i = 0; i < names.length; i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append(names[i]).append(' ').append(types[i]);
            if (nullable[i]) {
                sb.append('?');
            }
        }
        return sb.append(')').toString();
    }

    /** Collects fields and builds a {@link Schema}. */
    public static final class Builder {
        private final List<String> names = new ArrayList<>();
        private final List<ColumnType> types = new ArrayList<>();
        private final List<Class<?>> javaTypes = new ArrayList<>();
        private final List<Boolean> nullable = new ArrayList<>();

        private Builder() {}

        /** Adds a {@code long} field that cannot be null. */
        public Builder addLong(String name) {
            return addLong(name, false);
        }

        /** Adds a {@code long} field; {@code nullable} says whether it can hold nulls. */
        public Builder addLong(String name, boolean nullable) {
            return add(name, ColumnType.LONG, long.class, nullable);
        }

        /** Adds an {@code int} field that cannot be null. */
        public Builder addInt(String name) {
            return addInt(name, false);
        }

        /** Adds an {@code int} field; {@code nullable} says whether it can hold nulls. */
        public Builder addInt(String name, boolean nullable) {
            return add(name, ColumnType.INT, int.class, nullable);
        }

        /** Adds a {@code double} field that cannot be null. */
        public Builder addDouble(String name) {
            return addDouble(name, false);
        }

        /** Adds a {@code double} field; {@code nullable} says whether it can hold nulls. */
        public Builder addDouble(String name, boolean nullable) {
            return add(name, ColumnType.DOUBLE, double.class, nullable);
        }

        /** Adds a {@code boolean} field that cannot be null. */
        public Builder addBoolean(String name) {
            return addBoolean(name, false);
        }

        /** Adds a {@code boolean} field; {@code nullable} says whether it can hold nulls. */
        public Builder addBoolean(String name, boolean nullable) {
            return add(name, ColumnType.BOOLEAN, boolean.class, nullable);
        }

        /** Adds a nullable reference-typed field. Use the three-argument form for a String that cannot be null. */
        public Builder addObject(String name, Class<?> type) {
            return addObject(name, type, true);
        }

        /**
         * Adds a reference-typed field; {@code nullable} says whether it can hold nulls. Only
         * {@code String} columns can be non-nullable: a field of any other class is always nullable.
         */
        public Builder addObject(String name, Class<?> type, boolean nullable) {
            if (type.isPrimitive()) {
                throw new IllegalArgumentException("use the primitive add method for " + type);
            }
            return add(name, ColumnType.OBJECT, type, nullable || type != String.class);
        }

        /** Builds the schema. */
        public Schema build() {
            return new Schema(names, types, javaTypes, nullable);
        }

        private Builder add(String name, ColumnType type, Class<?> javaType, boolean isNullable) {
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("field name must not be blank");
            }
            if (names.contains(name)) {
                throw new IllegalArgumentException("duplicate field name: " + name);
            }
            names.add(name);
            types.add(type);
            javaTypes.add(javaType);
            nullable.add(isNullable);
            return this;
        }
    }
}
