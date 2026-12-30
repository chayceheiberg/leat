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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SqlErrorTest {

    private static SqlSyntaxException reject(String sql) {
        return assertThrows(SqlSyntaxException.class, () -> Sql.parse(sql), sql);
    }

    private static void assertAt(SqlSyntaxException e, String code, int line, int column) {
        assertEquals(code, e.code(), e.getMessage());
        assertEquals(line, e.line(), e.getMessage());
        assertEquals(column, e.column(), e.getMessage());
    }

    // ---- rejected examples of section 2.6 ----

    @Test
    void aggregateOverUnboundedStreamIsE103() {
        SqlSyntaxException e = reject("SELECT symbol, COUNT(*) FROM trades GROUP BY symbol");
        assertAt(e, "E103", 1, 37);
    }

    @Test
    void aggregateWithoutGroupByIsE103() {
        assertAt(reject("SELECT COUNT(*) FROM trades"), "E103", 1, 8);
        assertAt(reject("SELECT a, 1 + sum(a) FROM trades"), "E103", 1, 15);
    }

    @Test
    void aggregateInWhereIsE103() {
        assertAt(reject("SELECT a FROM t WHERE COUNT(*) > 1 GROUP BY TUMBLE(1s)"), "E103", 1, 23);
    }

    @Test
    void joinWithoutWithinIsE104() {
        SqlSyntaxException e =
                reject("SELECT * FROM trades JOIN quotes ON trades.symbol = quotes.symbol");
        assertAt(e, "E104", 1, 66);
        assertTrue(e.detail().contains("WITHIN"));
    }

    @Test
    void joinWithoutWithinBeforeWhereIsE104() {
        assertAt(reject("SELECT * FROM a JOIN b ON a.k = b.k WHERE a.x > 1"), "E104", 1, 37);
    }

    // ---- E107, the parts that are decidable from the text ----

    @Test
    void zeroWindowParametersAreE107() {
        assertAt(reject("SELECT COUNT(*) FROM t GROUP BY TUMBLE(0s)"), "E107", 1, 40);
        assertAt(reject("SELECT COUNT(*) FROM t GROUP BY SESSION(0ms)"), "E107", 1, 41);
        assertAt(reject("SELECT COUNT(*) FROM t GROUP BY HOP(0s, 1s)"), "E107", 1, 37);
        assertAt(reject("SELECT COUNT(*) FROM t GROUP BY HOP(5s, 0s)"), "E107", 1, 41);
    }

    @Test
    void slideLongerThanSizeIsE107() {
        assertAt(reject("SELECT COUNT(*) FROM t GROUP BY HOP(5s, 6s)"), "E107", 1, 41);
        assertAt(reject("SELECT COUNT(*) FROM t GROUP BY HOP(1m, 61s)"), "E107", 1, 41);
    }

    @Test
    void slideEqualToSizeAndMixedUnitsAreFine() {
        Sql.parse("SELECT COUNT(*) FROM t GROUP BY HOP(5s, 5s)");
        Sql.parse("SELECT COUNT(*) FROM t GROUP BY HOP(1m, 60s)");
        Sql.parse("SELECT COUNT(*) FROM t GROUP BY HOP(1d, 1ms)");
    }

    @Test
    void havingWithoutAWindowIsE103() {
        assertAt(reject("SELECT a FROM t HAVING a > 1"), "E103", 1, 17);
        assertAt(reject("SELECT a FROM t WHERE a > 1 HAVING COUNT(*) > 1"), "E103", 1, 29);
    }

    // ---- E001 ----

    @Test
    void caseMistakes() {
        assertAt(reject("SELECT CASE END FROM t"), "E001", 1, 13);
        assertAt(reject("SELECT CASE ELSE 1 END FROM t"), "E001", 1, 13);
        assertAt(reject("SELECT CASE a THEN 1 END FROM t"), "E001", 1, 15);
        assertAt(reject("SELECT CASE WHEN a END FROM t"), "E001", 1, 20);
        assertAt(reject("SELECT CASE WHEN a THEN 1 FROM t"), "E001", 1, 27);
        assertAt(reject("SELECT CASE WHEN a THEN 1 ELSE 2 WHEN b THEN 3 END FROM t"), "E001", 1, 34);
        assertAt(reject("SELECT a FROM t HAVING"), "E103", 1, 17);
        assertAt(reject("SELECT a FROM t GROUP BY TUMBLE(1s) HAVING a WHERE b"), "E001", 1, 46);
    }

    @Test
    void deeplyNestedCaseIsRejectedNotAStackOverflow() {
        String sql = "SELECT " + "CASE WHEN a THEN ".repeat(20_000) + "1" + " END".repeat(20_000) + " FROM t";
        assertEquals("E001", reject(sql).code());
    }

    @Test
    void aRecordStarIsOnlyAWholeSelectItem() {
        assertAt(reject("SELECT COUNT(venue.*) FROM t GROUP BY TUMBLE(1s)"), "E001", 1, 20);
        assertAt(reject("SELECT venue.* AS v FROM t"), "E001", 1, 16);
        assertAt(reject("SELECT a FROM t WHERE venue.* = 1"), "E001", 1, 29);
        assertAt(reject("SELECT a, venue. FROM t"), "E001", 1, 18);
    }

    @Test
    void positionsAreLineAndColumn() {
        assertAt(reject("SELECT FROM t"), "E001", 1, 8);
        assertAt(reject("SELECT a\nFROM t\nWHERE"), "E001", 3, 6);
        assertAt(reject("SELECT a\n  FROM t\n  WHERE a >> 1"), "E001", 3, 12);
        assertAt(reject("SELECT a FROM"), "E001", 1, 14);
        assertAt(reject(""), "E001", 1, 1);
    }

    @Test
    void messageNamesWhatWasExpectedAndFound() {
        SqlSyntaxException e = reject("SELECT a FROM t WHERE");
        assertTrue(e.getMessage().startsWith("E001 at line 1, column 22:"), e.getMessage());
        assertTrue(e.detail().contains("expected an expression"), e.detail());
        assertTrue(e.detail().contains("end of input"), e.detail());

        e = reject("SELECT a FROM t GROUP x");
        assertTrue(e.detail().contains("keyword BY"), e.detail());
        assertTrue(e.detail().contains("'x'"), e.detail());
    }

    @Test
    void errorsAreReportedAtTheEarliestProblemEvenBeforeALaterLexicalError() {
        assertAt(reject("SELECT FROM t WHERE #"), "E001", 1, 8);
        assertAt(reject("SELECT a FROM t WHERE #"), "E001", 1, 23);
    }

    @Test
    void emptyAndStructuralMistakes() {
        reject("");
        reject("   -- nothing");
        reject("FROM t");
        reject("SELECT a");
        reject("SELECT FROM t");
        reject("SELECT * , a FROM t");
        reject("SELECT a, FROM t");
        reject("SELECT a FROM");
        reject("SELECT a FROM t WHERE");
        reject("SELECT a FROM t GROUP BY");
        reject("SELECT a FROM t; SELECT b FROM t");
        reject("SELECT a FROM t;;");
        reject("SELECT a FROM t extra tokens");
        reject("SELECT a FROM t WHERE a = 1 GROUP BY TUMBLE(1s) WHERE b = 2");
        reject("SELECT a FROM t GROUP BY TUMBLE(1s) WHERE a = 1");
    }

    @Test
    void reservedWordsCannotBeIdentifiers() {
        for (String word : Lexer.RESERVED) {
            if (!word.equals("TRUE") && !word.equals("FALSE") && !word.equals("NULL")) {
                reject("SELECT " + word + " FROM t");
            }
            reject("SELECT a FROM " + word);
            reject("SELECT a AS " + word + " FROM t");
        }
        reject("SELECT select FROM t");
        reject("SELECT a FROM t WHERE group = 1");
    }

    @Test
    void timestampIsOnlySpecialAfterUse() {
        reject("SELECT * FROM t USE x");
        reject("SELECT * FROM t USE TIMESTAMP");
        reject("SELECT * FROM t USE TIMESTAMP t.x");
        reject("SELECT * FROM t USE");
    }

    @Test
    void expressionMistakes() {
        reject("SELECT a b c FROM t");
        reject("SELECT (a FROM t");
        reject("SELECT a) FROM t");
        reject("SELECT a + FROM t");
        reject("SELECT a < b < c FROM t");
        reject("SELECT a = b = c FROM t");
        reject("SELECT a BETWEEN 1 FROM t");
        reject("SELECT a BETWEEN 1 AND FROM t");
        reject("SELECT a NOT BETWEEN 1 AND 2 FROM t");
        reject("SELECT a IS FROM t");
        reject("SELECT a IS 1 FROM t");
        reject("SELECT a IS NOT FROM t");
        reject("SELECT a IS NOT 5 FROM t");
        reject("SELECT a IS NULL IS NULL FROM t");
        reject("SELECT a = b IS NULL FROM t");
        reject("SELECT a IS NOT NOT NULL FROM t");
        reject("SELECT a NOT NULL FROM t");
        reject("SELECT is FROM t");
        reject("SELECT a != b FROM t");
        reject("SELECT a == b FROM t");
        reject("SELECT a IN (1) FROM t");
        reject("SELECT f(*, a) FROM t");
        reject("SELECT f(a,) FROM t");
        reject("SELECT f(a FROM t");
        reject("SELECT t. FROM t");
        reject("SELECT a..c FROM t");
        reject("SELECT a FROM t WHERE NOT");
    }

    @Test
    void windowMistakes() {
        reject("SELECT COUNT(*) FROM t GROUP BY TUMBLE()");
        reject("SELECT COUNT(*) FROM t GROUP BY TUMBLE(10)");
        reject("SELECT COUNT(*) FROM t GROUP BY TUMBLE(a)");
        reject("SELECT COUNT(*) FROM t GROUP BY TUMBLE(10s, 5s)");
        reject("SELECT COUNT(*) FROM t GROUP BY HOP(10s)");
        reject("SELECT COUNT(*) FROM t GROUP BY HOP(10s 5s)");
        reject("SELECT COUNT(*) FROM t GROUP BY SESSION(5s, 1s)");
        reject("SELECT COUNT(*) FROM t GROUP BY TUMBLE 10s");
        reject("SELECT COUNT(*) FROM t GROUP BY TUMBLE(10s");
        reject("SELECT COUNT(*) FROM t GROUP BY a + TUMBLE(10s)");
    }

    @Test
    void atMostOneWindow() {
        SqlSyntaxException e = reject("SELECT COUNT(*) FROM t GROUP BY TUMBLE(1s), SESSION(2s)");
        assertAt(e, "E001", 1, 45);
        reject("SELECT COUNT(*) FROM t GROUP BY TUMBLE(1s), TUMBLE(1s)");
    }

    @Test
    void joinMistakes() {
        reject("SELECT * FROM a JOIN b WITHIN 1s");
        reject("SELECT * FROM a JOIN ON a.x = b.x WITHIN 1s");
        reject("SELECT * FROM a JOIN b ON a.x = b.x WITHIN");
        reject("SELECT * FROM a JOIN b ON a.x = b.x WITHIN 5");
        reject("SELECT * FROM a JOIN b ON a.x = b.x WITHIN x");
        reject("SELECT * FROM a, b");
        reject("SELECT * FROM a JOIN b ON a.x = b.x WITHIN 1s JOIN c ON b.x = c.x WITHIN 1s");
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "SELECT 10S FROM t", "SELECT 10M FROM t", "SELECT 10sec FROM t", "SELECT 1w FROM t",
        "SELECT 5mo FROM t", "SELECT 2.5s FROM t", "SELECT 1e3 FROM t", "SELECT 10 s FROM t WHERE 1 = 2 3",
        "SELECT 99999999999999999999 FROM t", "SELECT 99999999999999999999s FROM t",
        "SELECT 1_000 FROM t", "SELECT 12abc FROM t", "SELECT 10ss FROM t"
    })
    void badNumbersAndDurations(String sql) {
        assertEquals("E001", reject(sql).code());
    }

    @Test
    void durationUnitsAreLowerCaseOnly() {
        SqlSyntaxException e = reject("SELECT COUNT(*) FROM t GROUP BY TUMBLE(10S)");
        assertAt(e, "E001", 1, 40);
        assertTrue(e.detail().contains("lower case"), e.detail());
    }

    @Test
    void lexicalErrors() {
        assertAt(reject("SELECT 'abc FROM t"), "E001", 1, 8);
        assertAt(reject("SELECT \"abc FROM t"), "E001", 1, 8);
        assertAt(reject("SELECT \"\" FROM t"), "E001", 1, 8);
        assertAt(reject("SELECT a /* never closed FROM t"), "E001", 1, 10);
        assertAt(reject("SELECT a FROM t WHERE a = $1"), "E001", 1, 27);
        assertAt(reject("SELECT a FROM t WHERE a = \u00e9"), "E001", 1, 27);
        assertAt(reject("SELECT a FROM t WHERE a = [1]"), "E001", 1, 27);
        assertAt(reject("SELECT a FROM t WHERE a = `b`"), "E001", 1, 27);
        assertAt(reject("SELECT \u0000 FROM t"), "E001", 1, 8);
    }

    @Test
    void quotedIdentifierCannotBeAWindowOrFunctionKeyword() {
        reject("SELECT COUNT(*) FROM t GROUP BY \"TUMBLE\"(10s)");
    }

    @Test
    void deepNestingIsRejectedNotAStackOverflow() {
        String open = "(".repeat(100_000);
        assertEquals("E001", reject("SELECT " + open + " FROM t").code());
        assertEquals("E001", reject("SELECT " + "-".repeat(100_000) + "1 FROM t").code());
        assertEquals("E001", reject("SELECT a FROM t WHERE " + "NOT ".repeat(100_000) + "a").code());
        assertEquals("E001", reject("SELECT " + "f(".repeat(100_000) + "1 FROM t").code());
    }

    @Test
    void longFlatChainsAreCappedButModerateOnesWork() {
        Sql.parse("SELECT " + "1 + ".repeat(500) + "1 FROM t");
        assertEquals("E001", reject("SELECT " + "1 + ".repeat(100_000) + "1 FROM t").code());
    }
}
