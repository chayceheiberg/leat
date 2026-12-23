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
 * Thrown when a query is rejected while it is being parsed.
 *
 * <p>Carries the error code from section 8 of the language document ({@code E001} for plain
 * syntax errors, and a few static errors that need no schema to detect), and the position in the
 * source where the problem was found.
 */
public final class SqlSyntaxException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final String code;
    private final String detail;
    private final int line;
    private final int column;

    /**
     * Creates an exception.
     *
     * @param code error code such as {@code E001}
     * @param detail human readable description, without the code and position
     * @param line line of the problem, starting at 1
     * @param column column of the problem, starting at 1
     */
    public SqlSyntaxException(String code, String detail, int line, int column) {
        super(code + " at line " + line + ", column " + column + ": " + detail);
        this.code = code;
        this.detail = detail;
        this.line = line;
        this.column = column;
    }

    /** Returns the error code, such as {@code E001}. */
    public String code() {
        return code;
    }

    /** Returns the description without the code and position. */
    public String detail() {
        return detail;
    }

    /** Returns the line of the problem, starting at 1. */
    public int line() {
        return line;
    }

    /** Returns the column of the problem, starting at 1. */
    public int column() {
        return column;
    }
}
