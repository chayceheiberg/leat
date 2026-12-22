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

/**
 * Thrown when a schema does not fit what is being done with it: two schemas that should be equal
 * are not, a named field is missing, or a field has the wrong type for its use.
 *
 * <p>A schema that is {@code null} is a different mistake and fails with
 * {@link IllegalArgumentException}.
 */
public final class SchemaException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /** Creates the exception with {@code message}. */
    public SchemaException(String message) {
        super(message);
    }
}
