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

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Splits query text into tokens. A lexical error does not throw; it ends the token list with an
 * {@link Token.Type#ERROR} token, so that a syntax error earlier in the text is reported first.
 */
final class Lexer {

    /** The reserved words of section 3. */
    static final Set<String> RESERVED = Set.of(
            "AND", "AS", "BETWEEN", "BY", "CASE", "ELSE", "END", "FALSE", "FROM", "GROUP", "HAVING", "HOP", "IS",
            "JOIN", "NOT", "NULL", "ON", "OR", "SELECT", "SESSION", "THEN", "TRUE", "TUMBLE", "USE", "WHEN",
            "WHERE", "WITHIN");

    private final String src;
    private final int len;
    private int pos;
    private int line = 1;
    private int col = 1;
    private final List<Token> out = new ArrayList<>();

    private Lexer(String src) {
        this.src = src;
        this.len = src.length();
    }

    static List<Token> tokenize(String src) {
        Lexer lx = new Lexer(src);
        lx.run();
        return lx.out;
    }

    static boolean isReserved(String word) {
        return RESERVED.contains(word.toUpperCase(Locale.ROOT));
    }

    /** Returns whether {@code name} can be written without quotes. */
    static boolean isPlainIdentifier(String name) {
        if (name.isEmpty() || !isIdentStart(name.charAt(0))) {
            return false;
        }
        for (int i = 1; i < name.length(); i++) {
            if (!isIdentPart(name.charAt(i))) {
                return false;
            }
        }
        return !isReserved(name);
    }

    private static boolean isIdentStart(char c) {
        return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_';
    }

    private static boolean isDigit(char c) {
        return c >= '0' && c <= '9';
    }

    private static boolean isIdentPart(char c) {
        return isIdentStart(c) || isDigit(c);
    }

    private char at(int i) {
        return i < len ? src.charAt(i) : '\0';
    }

    private void advance() {
        if (src.charAt(pos) == '\n') {
            line++;
            col = 1;
        } else {
            col++;
        }
        pos++;
    }

    private void emit(Token.Type type, String text, int l, int c) {
        out.add(new Token(type, text, l, c));
    }

    private void error(String message, int l, int c) {
        emit(Token.Type.ERROR, message, l, c);
    }

    private void run() {
        while (true) {
            if (!skipTrivia()) {
                return;
            }
            if (pos >= len) {
                emit(Token.Type.EOF, "", line, col);
                return;
            }
            if (!next()) {
                return;
            }
        }
    }

    /** Skips whitespace and comments. Returns false after reporting an unterminated comment. */
    private boolean skipTrivia() {
        while (pos < len) {
            char c = src.charAt(pos);
            if (c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f') {
                advance();
            } else if (c == '-' && at(pos + 1) == '-') {
                while (pos < len && src.charAt(pos) != '\n') {
                    advance();
                }
            } else if (c == '/' && at(pos + 1) == '*') {
                int l = line;
                int cc = col;
                advance();
                advance();
                while (pos < len && !(src.charAt(pos) == '*' && at(pos + 1) == '/')) {
                    advance();
                }
                if (pos >= len) {
                    error("unterminated comment", l, cc);
                    return false;
                }
                advance();
                advance();
            } else {
                break;
            }
        }
        return true;
    }

    /** Lexes one token. Returns false after reporting an error. */
    private boolean next() {
        char c = src.charAt(pos);
        int l = line;
        int cc = col;
        if (isIdentStart(c)) {
            int start = pos;
            while (pos < len && isIdentPart(src.charAt(pos))) {
                advance();
            }
            String word = src.substring(start, pos);
            String upper = word.toUpperCase(Locale.ROOT);
            if (RESERVED.contains(upper)) {
                emit(Token.Type.KEYWORD, upper, l, cc);
            } else {
                emit(Token.Type.IDENT, word, l, cc);
            }
            return true;
        }
        if (isDigit(c)) {
            return number(l, cc);
        }
        if (c == '\'') {
            return quoted('\'', Token.Type.STRING, "string literal", l, cc);
        }
        if (c == '"') {
            return quoted('"', Token.Type.QUOTED_IDENT, "quoted identifier", l, cc);
        }
        String sym = switch (c) {
            case '<' -> at(pos + 1) == '>' ? "<>" : at(pos + 1) == '=' ? "<=" : "<";
            case '>' -> at(pos + 1) == '=' ? ">=" : ">";
            case '=', '+', '-', '*', '/', '%', '(', ')', ',', '.', ';' -> String.valueOf(c);
            default -> null;
        };
        if (sym == null) {
            error("unexpected character " + describeChar(c), l, cc);
            return false;
        }
        for (int i = 0; i < sym.length(); i++) {
            advance();
        }
        emit(Token.Type.SYMBOL, sym, l, cc);
        return true;
    }

    private static String describeChar(char c) {
        if (c >= 0x20 && c < 0x7f) {
            return "'" + c + "'";
        }
        return String.format("U+%04X", (int) c);
    }

    private boolean number(int l, int cc) {
        int start = pos;
        while (pos < len && isDigit(src.charAt(pos))) {
            advance();
        }
        boolean decimal = false;
        if (at(pos) == '.' && isDigit(at(pos + 1))) {
            decimal = true;
            advance();
            while (pos < len && isDigit(src.charAt(pos))) {
                advance();
            }
        }
        int numberEnd = pos;
        if (isIdentStart(at(pos))) {
            while (pos < len && isIdentPart(src.charAt(pos))) {
                advance();
            }
            String suffix = src.substring(numberEnd, pos);
            if (decimal) {
                error("a decimal number cannot have a unit: '" + src.substring(start, pos) + "'", l, cc);
                return false;
            }
            if (DurationUnit.ofSuffix(suffix) == null) {
                error("'" + suffix + "' is not a duration unit in '" + src.substring(start, pos)
                        + "'; units are ms, s, m, h, d in lower case", l, cc);
                return false;
            }
            String digits = src.substring(start, numberEnd);
            if (!fitsLong(digits)) {
                error("duration amount out of range: '" + digits + "'", l, cc);
                return false;
            }
            emit(Token.Type.DURATION, src.substring(start, pos), l, cc);
            return true;
        }
        String text = src.substring(start, numberEnd);
        if (!decimal && !fitsLong(text)) {
            error("integer literal out of range: '" + text + "'", l, cc);
            return false;
        }
        emit(decimal ? Token.Type.DECIMAL : Token.Type.INTEGER, text, l, cc);
        return true;
    }

    private static boolean fitsLong(String digits) {
        try {
            Long.parseLong(digits);
            return true;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    private boolean quoted(char quote, Token.Type type, String what, int l, int cc) {
        advance();
        StringBuilder sb = new StringBuilder();
        while (pos < len) {
            char c = src.charAt(pos);
            if (c == quote) {
                if (at(pos + 1) == quote) {
                    sb.append(quote);
                    advance();
                    advance();
                    continue;
                }
                advance();
                if (type == Token.Type.QUOTED_IDENT && sb.length() == 0) {
                    error("empty quoted identifier", l, cc);
                    return false;
                }
                emit(type, sb.toString(), l, cc);
                return true;
            }
            sb.append(c);
            advance();
        }
        error("unterminated " + what, l, cc);
        return false;
    }
}
