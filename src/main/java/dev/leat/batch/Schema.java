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
    private final Map<String, Integer> indexByName;

    private Schema(List<String> names, List<ColumnType> types, List<Class<?>> javaTypes) {
        this.names = names.toArray(new String[0]);
        this.types = types.toArray(new ColumnType[0]);
        this.javaTypes = javaTypes.toArray(new Class<?>[0]);
        this.indexByName = new HashMap<>();
        for (int i = 0; i < this.names.length; i++) {
            indexByName.put(this.names[i], i);
        }
    }

    /** Returns a new builder. */
    public static Builder builder() {
        return new Builder();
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

    /** Returns the Java type of field {@code i}: a primitive class, or the declared class for objects. */
    public Class<?> javaType(int i) {
        return javaTypes[i];
    }

    /**
     * Returns the position of the named field.
     *
     * @throws IllegalArgumentException if there is no such field
     */
    public int indexOf(String name) {
        Integer index = indexByName.get(name);
        if (index == null) {
            throw new IllegalArgumentException("no field named '" + name + "' in " + this);
        }
        return index;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof Schema other
                && Arrays.equals(names, other.names)
                && Arrays.equals(types, other.types)
                && Arrays.equals(javaTypes, other.javaTypes);
    }

    @Override
    public int hashCode() {
        return 31 * (31 * Arrays.hashCode(names) + Arrays.hashCode(types)) + Arrays.hashCode(javaTypes);
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder("Schema(");
        for (int i = 0; i < names.length; i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append(names[i]).append(' ').append(types[i]);
        }
        return sb.append(')').toString();
    }

    /** Collects fields and builds a {@link Schema}. */
    public static final class Builder {
        private final List<String> names = new ArrayList<>();
        private final List<ColumnType> types = new ArrayList<>();
        private final List<Class<?>> javaTypes = new ArrayList<>();

        private Builder() {}

        /** Adds a {@code long} field. */
        public Builder addLong(String name) {
            return add(name, ColumnType.LONG, long.class);
        }

        /** Adds an {@code int} field. */
        public Builder addInt(String name) {
            return add(name, ColumnType.INT, int.class);
        }

        /** Adds a {@code double} field. */
        public Builder addDouble(String name) {
            return add(name, ColumnType.DOUBLE, double.class);
        }

        /** Adds a {@code boolean} field. */
        public Builder addBoolean(String name) {
            return add(name, ColumnType.BOOLEAN, boolean.class);
        }

        /** Adds a reference-typed field. */
        public Builder addObject(String name, Class<?> type) {
            if (type.isPrimitive()) {
                throw new IllegalArgumentException("use the primitive add method for " + type);
            }
            return add(name, ColumnType.OBJECT, type);
        }

        /** Builds the schema. */
        public Schema build() {
            return new Schema(names, types, javaTypes);
        }

        private Builder add(String name, ColumnType type, Class<?> javaType) {
            if (name == null || name.isBlank()) {
                throw new IllegalArgumentException("field name must not be blank");
            }
            if (names.contains(name)) {
                throw new IllegalArgumentException("duplicate field name: " + name);
            }
            names.add(name);
            types.add(type);
            javaTypes.add(javaType);
            return this;
        }
    }
}
