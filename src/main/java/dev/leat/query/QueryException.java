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

/**
 * A query was rejected before it started. The code is one of the error codes of the language spec
 * (for example {@code E102}), and the message starts with it.
 */
public final class QueryException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final String code;

    /** Creates the exception for error {@code code} with a human-readable {@code detail}. */
    public QueryException(String code, String detail) {
        super(code + ": " + detail);
        this.code = code;
    }

    /** Returns the error code, such as {@code E105}. */
    public String code() {
        return code;
    }
}
