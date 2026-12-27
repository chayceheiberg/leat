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
package dev.leat.internal.operator;

import dev.leat.batch.Batch;
import dev.leat.batch.Schema;
import dev.leat.internal.checkpoint.Stateful;
import dev.leat.operator.Operator;
import dev.leat.time.EventKind;
import dev.leat.time.Validity;
import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.TreeSet;

/**
 * Groups events by key into sessions: runs of events where each is within a gap of the one before.
 * A session starts at its first event and ends one gap after its last, so its window is
 * {@code [first, last + gap)}. An event at time {@code t} extends its key's open session if
 * {@code t < last + gap}; an event at exactly {@code last + gap} starts a new session.
 *
 * <p>Sessions have no fixed boundaries, so they are tracked per key and their ends move as events
 * arrive. Different keys' sessions are independent, and two sessions of one key never overlap.
 *
 * <p><b>When rows come out.</b> A session is emitted when a watermark reaches its end, because
 * until then another event could still extend it. The end of the stream (a watermark at
 * {@link Validity#FOREVER}) emits everything. Output rows are in non-decreasing start order, as for
 * every windowed operator, and that can delay a finished session: if a key's session that started
 * earlier is still open, a later-starting session of another key that is already complete waits
 * behind it. Within one start time, order is unspecified.
 *
 * <p><b>Output.</b> Each row is an {@code INTERVAL} event whose validity is the session, with the
 * same columns as {@link TumblingAggregate}: keys, aggregates, {@code window_start},
 * {@code window_end}. The operator sends its own watermarks, the earliest start any session not yet
 * emitted can have, and consumes input watermarks.
 *
 * <p><b>Input.</b> Only {@code INTERVAL} rows are accepted, and only their sync time is used. Each
 * key's events must arrive in time order, which {@code Ingest} guarantees; an event earlier than its
 * key's previous one fails with {@link IllegalStateException}, as does an event behind the latest
 * input watermark. Filtered rows are skipped.
 *
 * <pre>{@code
 * SessionAggregate agg = SessionAggregate.from(trades).gap(5).groupBy("symbol").count("n").build();
 * }</pre>
 */
public final class SessionAggregate extends Operator implements Stateful {

    /** One session of one key. {@code seq} breaks ties so sessions have a stable order. */
    private static final class Session {
        /**
         * The order sessions are emitted in: by start, and by creation for sessions that start at the
         * same time. Creation follows the order rows arrive in, so this order does not depend on how
         * rows are split into batches.
         */
        static final Comparator<Session> EMIT_ORDER = (a, b) ->
                a.start != b.start ? Long.compare(a.start, b.start) : Long.compare(a.seq, b.seq);

        final List<Object> key;
        final long seq;
        final long start;
        long last;
        final AggregateSpec.State state;

        Session(List<Object> key, long seq, long start, AggregateSpec.State state) {
            this.key = key;
            this.seq = seq;
            this.start = start;
            this.last = start;
            this.state = state;
        }
    }

    private final long gap;
    private final AggregateSpec spec;
    private final AggregateOutput output;
    private final Map<List<Object>, Session> openByKey = new HashMap<>();
    // The open sessions, ordered by when they end (to close them) and by when they start (to
    // find the earliest). A session's end changes as it grows, so it is removed and re-added.
    private final TreeSet<Session> byEnd = new TreeSet<>((a, b) -> {
        long ea = a.last + gap();
        long eb = b.last + gap();
        return ea != eb ? Long.compare(ea, eb) : Long.compare(a.seq, b.seq);
    });
    private final TreeSet<Session> byStart = new TreeSet<>(Session.EMIT_ORDER);
    // Sessions that can no longer grow but have not been emitted yet, in the order they go out.
    private final PriorityQueue<Session> closed = new PriorityQueue<>(Session.EMIT_ORDER);
    private long nextSeq;
    private long inputWatermark = Long.MIN_VALUE;
    private long outputWatermark = Long.MIN_VALUE;

    private SessionAggregate(AggregateSpec spec, long gap) {
        this.spec = spec;
        this.gap = gap;
        this.output = new AggregateOutput(spec, this::emit);
    }

    private long gap() {
        return gap;
    }

    /** Starts building a session aggregate over batches with the given input schema. */
    public static Builder from(Schema inputSchema) {
        return new Builder(inputSchema);
    }

    @Override
    public String kind() {
        return "session-aggregate";
    }

    @Override
    public void saveState(DataOutput out) throws IOException {
        out.writeLong(nextSeq);
        out.writeLong(inputWatermark);
        out.writeLong(outputWatermark);
        // Sessions are written in the order they were created, so the same state always gives the
        // same bytes. The sets and queues are rebuilt on restore, and their order does not depend on
        // the order sessions are added in, because the sequence number breaks every tie.
        writeSessions(out, openByKey.values());
        writeSessions(out, closed);
    }

    private void writeSessions(DataOutput out, java.util.Collection<Session> sessions) throws IOException {
        List<Session> ordered = new ArrayList<>(sessions);
        ordered.sort(Comparator.comparingLong(s -> s.seq));
        out.writeInt(ordered.size());
        for (Session s : ordered) {
            out.writeLong(s.seq);
            out.writeLong(s.start);
            out.writeLong(s.last);
            spec.writeKey(out, s.key);
            spec.writeState(out, s.state);
        }
    }

    @Override
    public void restoreState(DataInput in) throws IOException {
        if (nextSeq != 0 || !openByKey.isEmpty() || !closed.isEmpty()) {
            throw new IllegalStateException("the aggregate already holds sessions");
        }
        nextSeq = in.readLong();
        inputWatermark = in.readLong();
        outputWatermark = in.readLong();
        for (Session s : readSessions(in)) {
            openByKey.put(s.key, s);
            byEnd.add(s);
            byStart.add(s);
        }
        closed.addAll(readSessions(in));
    }

    private List<Session> readSessions(DataInput in) throws IOException {
        int count = in.readInt();
        if (count < 0) {
            throw new IOException("negative session count " + count);
        }
        List<Session> sessions = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            long seq = in.readLong();
            long start = in.readLong();
            long last = in.readLong();
            List<Object> key = spec.readKey(in);
            Session s = new Session(key, seq, start, spec.readState(in));
            s.last = last;
            sessions.add(s);
        }
        return sessions;
    }

    /** Returns the schema of the batches this operator produces. */
    public Schema outputSchema() {
        return spec.outputSchema;
    }

    @Override
    public void onBatch(Batch in) {
        try {
            for (int row = 0; row < in.count(); row++) {
                EventKind kind = in.kind(row);
                if (kind == EventKind.WATERMARK) {
                    advance(in.syncTimes()[row]);
                } else if (!in.filtered().get(row)) {
                    if (kind != EventKind.INTERVAL) {
                        throw new IllegalArgumentException("only INTERVAL rows can be windowed, not " + kind);
                    }
                    add(in, row);
                }
            }
            output.flush();
        } finally {
            in.release();
        }
    }

    /** Adds one event to its key's open session, or starts a new session. */
    private void add(Batch in, int row) {
        long t = in.syncTimes()[row];
        if (t < inputWatermark) {
            throw new IllegalStateException("event at " + t + " is behind watermark " + inputWatermark);
        }
        if (t > Long.MAX_VALUE - gap) {
            throw new IllegalArgumentException("event time " + t + " is too large for a gap of " + gap);
        }
        List<Object> key = spec.keyOf(in, row);
        Session session = openByKey.get(key);
        if (session != null && t < session.last) {
            throw new IllegalStateException(
                    "event at " + t + " is earlier than the previous event " + session.last + " for its key");
        }
        if (session != null && t < session.last + gap) {
            byEnd.remove(session);
            session.last = t;
            byEnd.add(session);
        } else {
            if (session != null) {
                // The gap has passed for this key: the old session can no longer grow.
                byEnd.remove(session);
                byStart.remove(session);
                closed.add(session);
            }
            session = new Session(key, nextSeq++, t, spec.newState());
            openByKey.put(key, session);
            byEnd.add(session);
            byStart.add(session);
        }
        spec.update(session.state, in, row);
    }

    /** Handles an input watermark: closes and emits the sessions it completes, then our watermark. */
    private void advance(long watermark) {
        if (watermark <= inputWatermark) {
            return;
        }
        inputWatermark = watermark;
        boolean end = watermark == Validity.FOREVER;
        while (!byEnd.isEmpty() && (end || byEnd.first().last + gap <= watermark)) {
            Session s = byEnd.pollFirst();
            byStart.remove(s);
            openByKey.remove(s.key);
            closed.add(s);
        }
        // A closed session goes out once the watermark has reached its end, and only when no session
        // that comes before it in the emit order is still open. Waiting for one that starts at the same
        // time as well, not only for an earlier start, keeps the order of such sessions the same
        // however the rows were batched.
        while (!closed.isEmpty()) {
            Session s = closed.peek();
            boolean complete = end || s.last + gap <= watermark;
            boolean earliest = byStart.isEmpty() || Session.EMIT_ORDER.compare(s, byStart.first()) < 0;
            if (!complete || !earliest) {
                break;
            }
            closed.poll();
            output.writeWindow(s.start, s.last + gap, s.key, s.state);
        }
        // Anything not yet emitted starts at or after the earliest unemitted session, and any
        // session not yet seen starts at or after the watermark.
        long promise = watermark;
        if (!byStart.isEmpty()) {
            promise = Math.min(promise, byStart.first().start);
        }
        if (!closed.isEmpty()) {
            promise = Math.min(promise, closed.peek().start);
        }
        if (promise > outputWatermark) {
            output.writeWatermark(promise);
            outputWatermark = promise;
        }
    }

    /** Collects the settings of a {@link SessionAggregate}. */
    public static final class Builder extends AggregateBuilder<Builder> {

        private long gap;

        private Builder(Schema input) {
            super(input);
        }

        @Override
        Builder self() {
            return this;
        }

        /**
         * Sets the session gap in ticks.
         *
         * @throws IllegalArgumentException if {@code ticks} is not positive
         */
        public Builder gap(long ticks) {
            if (ticks <= 0) {
                throw new IllegalArgumentException("session gap must be positive: " + ticks);
            }
            this.gap = ticks;
            return this;
        }

        /**
         * Builds the operator.
         *
         * @throws IllegalStateException if the gap was not set
         * @throws IllegalArgumentException if two output columns share a name
         */
        public SessionAggregate build() {
            if (gap == 0) {
                throw new IllegalStateException("session gap is not set");
            }
            return new SessionAggregate(spec(), gap);
        }
    }
}
