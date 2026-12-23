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

package dev.leat.internal.sql;

/** A binary operator, with its source text and precedence (higher binds tighter). */
public enum BinaryOp {
    /** {@code OR}. */
    OR("OR", 1),
    /** {@code AND}. */
    AND("AND", 2),
    /** {@code =}. */
    EQ("=", 4),
    /** {@code <>}. */
    NE("<>", 4),
    /** {@code <}. */
    LT("<", 4),
    /** {@code <=}. */
    LE("<=", 4),
    /** {@code >}. */
    GT(">", 4),
    /** {@code >=}. */
    GE(">=", 4),
    /** {@code +}. */
    ADD("+", 5),
    /** {@code -}. */
    SUB("-", 5),
    /** {@code *}. */
    MUL("*", 6),
    /** {@code /}. */
    DIV("/", 6),
    /** {@code %}. */
    MOD("%", 6);

    private final String symbol;
    private final int precedence;

    BinaryOp(String symbol, int precedence) {
        this.symbol = symbol;
        this.precedence = precedence;
    }

    /** Returns the source text of the operator. */
    public String symbol() {
        return symbol;
    }

    /** Returns the precedence level; a larger number binds tighter. */
    public int precedence() {
        return precedence;
    }
}
