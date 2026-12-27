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

import dev.leat.ingest.LatePolicy;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.UUID;
import org.junit.jupiter.api.Test;

/** Every supported value type, and nested records, in rows held for reordering and in group keys. */
class CheckpointValuesTest {

    enum Kind { RED, GREEN, BLUE }

    record Venue(String name, String country) {}

    record Event(long ts, Kind kind, Instant stamp, Duration took, LocalDate born, LocalDateTime moment, UUID uid,
            BigDecimal amount, BigInteger big, byte[] raw, Venue venue, Double v, int n, boolean flag, Integer maybe,
            Boolean maybeFlag) {}

    private static final CheckpointHarness<Event> H = new CheckpointHarness<>(Event.class);

    private static List<Object> events(long seed) {
        Random random = new Random(seed);
        List<Object> events = new ArrayList<>();
        long base = 0;
        for (int i = 0; i < 300; i++) {
            base += random.nextInt(3);
            long ts = Math.max(0, base - random.nextInt(15));
            boolean none = random.nextInt(6) == 0;
            events.add(new Event(ts,
                    none ? null : Kind.values()[random.nextInt(3)],
                    none ? null : Instant.ofEpochSecond(random.nextInt(1_000_000), random.nextInt(1_000_000_000)),
                    none ? null : Duration.ofMillis(random.nextInt(100_000) - 50_000),
                    none ? null : LocalDate.ofEpochDay(random.nextInt(40_000) - 20_000),
                    none ? null : LocalDateTime.of(2020, 1 + random.nextInt(12), 1 + random.nextInt(28),
                            random.nextInt(24), random.nextInt(60), random.nextInt(60), random.nextInt(1_000_000_000)),
                    none ? null : new UUID(random.nextLong(), random.nextLong()),
                    none ? null : new BigDecimal(BigInteger.valueOf(random.nextLong()), random.nextInt(8) - 3),
                    none ? null : BigInteger.valueOf(random.nextLong()).pow(1 + random.nextInt(3)).negate(),
                    none ? null : new byte[] {(byte) random.nextInt(256), 1, 2},
                    random.nextInt(4) == 0 ? null : new Venue(random.nextInt(5) == 0 ? null : "V" + random.nextInt(3),
                            random.nextBoolean() ? "US" : "UK"),
                    random.nextInt(4) == 0 ? null : random.nextInt(100) / 7.0,
                    random.nextInt(1000) - 500, random.nextBoolean(),
                    random.nextInt(4) == 0 ? null : random.nextInt(50), random.nextInt(4) == 0 ? null : random.nextBoolean()));
        }
        return events;
    }

    @Test
    void everySupportedTypeSurvivesInRowsHeldBackForReordering() throws IOException {
        H.check("rows", H.stream(15, LatePolicy.DROP, 1024),
                List.of("SELECT ts, kind, stamp, took, born, moment, uid, amount, big, \"venue.name\", \"venue.country\", v, n, flag, maybe, maybeFlag FROM r"),
                events(1), 31, 25);
    }

    @Test
    void aNullableNestedColumnWorksAsAGroupKey() throws IOException {
        // The query language groups only by text, whole numbers and booleans, so the other types
        // reach a checkpoint through the rows held back for reordering, which the test above covers.
        H.check("keys", H.stream(15, LatePolicy.DROP, 1024),
                List.of("SELECT \"venue.country\", \"venue.name\", COUNT(*) AS n, SUM(v) AS s FROM r "
                        + "GROUP BY \"venue.country\", \"venue.name\", TUMBLE(20ms)"),
                events(2), 32, 25);
    }
}
