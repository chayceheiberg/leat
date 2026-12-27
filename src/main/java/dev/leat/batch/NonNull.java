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

import java.lang.annotation.Documented;
import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Marks a record component as never null, for {@link Schema#of(Class)}:
 *
 * <pre>{@code
 * record Trade(long ts, @NonNull String symbol, Double price) {}
 * }</pre>
 *
 * <p>A {@code String} or a boxed {@code Long}, {@code Integer}, {@code Double} or {@code Boolean}
 * component is nullable unless it carries this annotation. A column that is not nullable rejects a
 * null with an error naming the column, and an unset one is {@code 0}, {@code false} or the empty
 * string. Primitives are never null, so the annotation changes nothing for them. Any other class is
 * always nullable, because there is no default value to fill in, and marking one is an error.
 *
 * <p>On a component whose type is a record, the annotation says the record is always present, so
 * its flattened columns keep their own nullability. Without it, a nested record may be null, so all
 * its columns are nullable.
 */
@Documented
@Retention(RetentionPolicy.RUNTIME)
@Target({ElementType.RECORD_COMPONENT, ElementType.FIELD, ElementType.METHOD, ElementType.PARAMETER})
public @interface NonNull {}
