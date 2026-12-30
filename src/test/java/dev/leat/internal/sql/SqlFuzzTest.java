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

import dev.leat.query.SqlSyntaxException;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/** Arbitrary input either parses or throws {@link SqlSyntaxException}; nothing else escapes. */
class SqlFuzzTest {

    private static final List<String> PIECES = List.of(
            "SELECT", "FROM", "WHERE", "GROUP", "BY", "JOIN", "ON", "WITHIN", "USE", "TIMESTAMP",
            "TUMBLE", "HOP", "SESSION", "AS", "AND", "OR", "NOT", "BETWEEN", "TRUE", "FALSE", "IS", "NULL",
            "HAVING", "CASE", "WHEN", "THEN", "ELSE", "END",
            "(", ")", ",", ".", ";", "*", "+", "-", "/", "%", "=", "<>", "<", "<=", ">", ">=",
            "--", "/*", "*/", "'", "''", "\"", "\"\"", "1", "42", "2.5", "10s", "5m", "500ms", "1d",
            "2h", "COUNT", "a", "b", "t", "x_1", "\n", " ", "\t", "\u00e9", "\u0000", "99999999999999999999");

    private static void check(String input) {
        try {
            Query q = Sql.parse(input);
            // Whatever parses must print and parse back to an equal tree.
            assertEquals(q, Sql.parse(Sql.format(q)), input);
        } catch (SqlSyntaxException e) {
            assertTrue(e.line() >= 1 && e.column() >= 1, "position of " + e.getMessage());
            assertTrue(e.code().matches("E\\d{3}"), e.code());
        } catch (Throwable t) {
            fail("input " + quote(input) + " escaped as " + t, t);
        }
    }

    private static String quote(String s) {
        return "[" + s.replace("\n", "\\n").replace("\u0000", "\\0") + "]";
    }

    @Test
    void randomCharacters() {
        Random rnd = new Random(1);
        for (int i = 0; i < 20_000; i++) {
            int len = rnd.nextInt(40);
            StringBuilder sb = new StringBuilder();
            for (int j = 0; j < len; j++) {
                sb.append((char) rnd.nextInt(rnd.nextInt(10) == 0 ? 0x3000 : 128));
            }
            check(sb.toString());
        }
    }

    @Test
    void randomTokenSoup() {
        Random rnd = new Random(2);
        for (int i = 0; i < 20_000; i++) {
            StringBuilder sb = new StringBuilder();
            int n = rnd.nextInt(30);
            for (int j = 0; j < n; j++) {
                sb.append(PIECES.get(rnd.nextInt(PIECES.size())));
                if (rnd.nextInt(4) != 0) {
                    sb.append(' ');
                }
            }
            check(sb.toString());
        }
    }

    @Test
    void mutationsOfValidQueries() {
        Random rnd = new Random(3);
        for (String base : SqlRoundTripTest.QUERIES) {
            // Every prefix of a valid query is checked.
            for (int cut = 0; cut <= base.length(); cut++) {
                check(base.substring(0, cut));
            }
            for (int i = 0; i < 2_000; i++) {
                StringBuilder sb = new StringBuilder(base);
                int edits = 1 + rnd.nextInt(3);
                for (int e = 0; e < edits && sb.length() > 0; e++) {
                    int at = rnd.nextInt(sb.length());
                    switch (rnd.nextInt(3)) {
                        case 0 -> sb.deleteCharAt(at);
                        case 1 -> sb.insert(at, PIECES.get(rnd.nextInt(PIECES.size())));
                        default -> sb.setCharAt(at, (char) (32 + rnd.nextInt(95)));
                    }
                }
                check(sb.toString());
            }
        }
    }

    @Test
    void pathologicalInputs() {
        check("");
        check("\u0000");
        check("SELECT " + "(".repeat(50_000));
        check("SELECT " + ")".repeat(50_000));
        check("SELECT " + "a,".repeat(50_000) + "a FROM t");
        check("SELECT a FROM t WHERE " + "a AND ".repeat(50_000) + "a");
        check("/*".repeat(10_000));
        check("'".repeat(10_001));
        check("\"".repeat(10_001));
        check("9".repeat(100_000));
        check("SELECT " + "9".repeat(100_000) + "s FROM t");
    }
}
