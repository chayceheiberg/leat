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

/** A running query hit an error in the data, such as a division by zero. The spec code is R201. */
public final class QueryRuntimeException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /** Creates the exception with a human-readable {@code detail}. */
    public QueryRuntimeException(String detail) {
        super("R201: " + detail);
    }
}
