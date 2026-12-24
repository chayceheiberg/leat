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

import static org.junit.jupiter.api.Assertions.assertEquals;

import dev.leat.ingest.RecordWriter;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Joins over keys and payload columns of every type, and the WITHIN distance. */
class JoinTypesTest {

    record L(long ts, long lk, double dk, boolean bk, int ik, String payload, double x, boolean flag, int n, long big) {}

    record R(long ts, long lk, double dk, boolean bk, int ik, String note, double y, boolean ok, int m, long wide) {}

    private static List<String> join(String on, String within, List<L> left, List<R> right) {
        List<String> out = new ArrayList<>();
        try (Engine engine = new Engine()) {
            engine.register(StreamDef.of("a", L.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
            engine.register(StreamDef.of("b", R.class, TickUnit.MILLISECONDS).withDefaultTimeColumn("ts"));
            CompiledQuery q = engine.query("SELECT a.payload AS p, b.note AS nt, a.x AS x, b.y AS y, a.flag AS f, "
                    + "b.ok AS k, a.n AS n, b.m AS m, a.big AS big, b.wide AS wide FROM a JOIN b ON " + on
                    + " WITHIN " + within);
            q.onRow(r -> out.add(r.getString("p") + "," + r.getString("nt") + "," + r.getDouble("x") + "," + r.getDouble("y")
                    + "," + r.getBoolean("f") + "," + r.getBoolean("k") + "," + r.getInt("n") + "," + r.getInt("m") + ","
                    + r.getLong("big") + "," + r.getLong("wide")));
            RecordWriter<L> lw = engine.writer("a", L.class);
            RecordWriter<R> rw = engine.writer("b", R.class);
            left.forEach(lw::append);
            right.forEach(rw::append);
        }
        return out;
    }

    private static L l(long ts, long lk, double dk, boolean bk, int ik, String p) {
        return new L(ts, lk, dk, bk, ik, p, 1.5, true, 7, 5_000_000_000L);
    }

    private static R r(long ts, long lk, double dk, boolean bk, int ik, String n) {
        return new R(ts, lk, dk, bk, ik, n, 2.5, false, 9, 6_000_000_000L);
    }

    private static final String ROW = ",1.5,2.5,true,false,7,9,5000000000,6000000000";

    @Test
    void joinsOnEachKeyType() {
        List<L> left = List.of(l(1000, 1, 0.5, true, 3, "p"));
        List<R> right = List.of(r(1000, 1, 0.5, true, 3, "n"));
        for (String key : List.of("a.lk = b.lk", "a.dk = b.dk", "a.bk = b.bk", "a.ik = b.ik")) {
            assertEquals(List.of("p,n" + ROW), join(key, "1s", left, right), key);
        }
        assertEquals(List.of("p,n" + ROW), join("a.lk = b.lk AND a.dk = b.dk AND a.bk = b.bk AND a.ik = b.ik"
                , "1s", left, right));
    }

    @Test
    void keysThatDifferDoNotMatch() {
        List<L> left = List.of(l(1000, 1, 0.5, true, 3, "p"));
        List<R> right = List.of(r(1000, 2, 0.25, false, 4, "n"));
        for (String key : List.of("a.lk = b.lk", "a.dk = b.dk", "a.bk = b.bk", "a.ik = b.ik")) {
            assertEquals(List.of(), join(key, "1s", left, right), key);
        }
    }

    @Test
    void positiveAndNegativeZeroAreTheSameDoubleKey() {
        assertEquals(List.of("p,n" + ROW),
                join("a.dk = b.dk", "1s", List.of(l(1000, 1, 0.0, true, 3, "p")), List.of(r(1000, 1, -0.0, true, 3, "n"))));
    }

    @Test
    void onlyEventsWithinTheDistanceMatchOnEitherSide() {
        List<L> left = List.of(l(1000, 1, 0, true, 0, "early"), l(9000, 1, 0, true, 0, "late"));
        List<R> right = List.of(r(1500, 1, 0, true, 0, "near"), r(5000, 1, 0, true, 0, "far"));
        List<String> rows = join("a.lk = b.lk", "1s", left, right);
        assertEquals(List.of("early,near" + ROW), rows);
        List<String> wide = join("a.lk = b.lk", "5s", left, right);
        assertEquals(3, wide.size(), wide.toString());
    }
}
