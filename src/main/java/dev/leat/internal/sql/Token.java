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

/** A lexical token with its position. */
record Token(Type type, String text, int line, int column) {

    /** The kinds of token. */
    enum Type {
        /** A reserved word; {@code text} is upper case. */
        KEYWORD,
        /** An unquoted identifier. */
        IDENT,
        /** A double-quoted identifier; {@code text} is the unescaped name. */
        QUOTED_IDENT,
        /** Digits. */
        INTEGER,
        /** Digits with a point. */
        DECIMAL,
        /** A string literal; {@code text} is the unescaped value. */
        STRING,
        /** An integer with a unit, such as {@code 10s}. */
        DURATION,
        /** An operator or punctuation mark. */
        SYMBOL,
        /** The end of input. */
        EOF,
        /** A lexical error; {@code text} is the message. */
        ERROR
    }

    boolean isKeyword(String word) {
        return type == Type.KEYWORD && text.equals(word);
    }

    boolean isSymbol(String symbol) {
        return type == Type.SYMBOL && text.equals(symbol);
    }

    /** Describes the token for an error message. */
    String describe() {
        return switch (type) {
            case EOF -> "end of input";
            case STRING -> "string literal '" + text.replace("'", "''") + "'";
            case QUOTED_IDENT -> "identifier \"" + text.replace("\"", "\"\"") + "\"";
            case KEYWORD -> "keyword " + text;
            default -> "'" + text + "'";
        };
    }
}
