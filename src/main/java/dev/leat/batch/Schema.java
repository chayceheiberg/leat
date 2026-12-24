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
     * {@code Double} and {@code Boolean} become nullable columns of the same types. A {@code String}
     * becomes an {@code OBJECT} column that is not nullable unless the component is marked
     * {@link Nullable}. Any other reference type becomes a nullable {@code OBJECT} column of that
     * class. {@code short}, {@code byte}, {@code char}, {@code float} and their boxed forms have no
     * column type; widen them in the record instead.
     *
     * @throws IllegalArgumentException if {@code type} is null or not a record
     * @throws SchemaException if the record has no components, one has an unsupported type, or a
     *     primitive component is marked {@link Nullable}
     */
    public static Schema of(Class<? extends Record> type) {
        if (type == null || !type.isRecord()) {
            throw new IllegalArgumentException("a record class is required, not " + type);
        }
        RecordComponent[] components = type.getRecordComponents();
        if (components.length == 0) {
            throw new SchemaException(type.getName() + " has no components, so it has no columns");
        }
        Builder b = builder();
        for (RecordComponent c : components) {
            Class<?> t = c.getType();
            boolean marked = c.isAnnotationPresent(Nullable.class);
            if (t.isPrimitive() && marked) {
                throw new SchemaException(unsupported(type, c, "is primitive, so it cannot be @Nullable; use "
                        + boxedName(t)));
            }
            if (t == long.class) {
                b.addLong(c.getName());
            } else if (t == int.class) {
                b.addInt(c.getName());
            } else if (t == double.class) {
                b.addDouble(c.getName());
            } else if (t == boolean.class) {
                b.addBoolean(c.getName());
            } else if (t.isPrimitive()) {
                throw new SchemaException(unsupported(type, c, "has no column type; use long, int or double"));
            } else if (t == Long.class) {
                b.addLong(c.getName(), true);
            } else if (t == Integer.class) {
                b.addInt(c.getName(), true);
            } else if (t == Double.class) {
                b.addDouble(c.getName(), true);
            } else if (t == Boolean.class) {
                b.addBoolean(c.getName(), true);
            } else if (BOXED.contains(t)) {
                throw new SchemaException(unsupported(type, c, "has no column type; use Long, Integer or Double"));
            } else {
                b.addObject(c.getName(), t, marked);
            }
        }
        return b.build();
    }

    private static final java.util.Set<Class<?>> BOXED = java.util.Set.of(Short.class, Byte.class, Character.class,
            Float.class);

    private static String boxedName(Class<?> primitive) {
        return primitive == long.class ? "Long"
                : primitive == int.class ? "Integer"
                : primitive == double.class ? "Double"
                : primitive == boolean.class ? "Boolean" : primitive.getSimpleName();
    }

    private static String unsupported(Class<?> type, RecordComponent c, String why) {
        return "component '" + c.getName() + "' of " + type.getName() + " (" + c.getType().getSimpleName() + ") " + why;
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

        /**
         * Adds a reference-typed field that cannot be null if it is a {@code String}. Any other class
         * is always nullable, because queries do not compute with it and an unset value has no
         * default.
         */
        public Builder addObject(String name, Class<?> type) {
            return addObject(name, type, false);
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
