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

import dev.leat.batch.Schema;
import dev.leat.internal.checkpoint.Stateful;
import dev.leat.internal.checkpoint.ValueException;
import dev.leat.internal.checkpoint.Values;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.zip.CRC32;

/**
 * The checkpoint file format, written and read as a whole in memory.
 *
 * <pre>
 * "LEATCKPT"  format version (int)
 * header      a list of text lines: each stream, then each query's SQL
 * sections    for each query, for each stateful stage: kind (text), length (int), state
 * CRC-32      of everything before it
 * </pre>
 *
 * <p>Writing builds the whole file before anything reaches the caller's stream, so the engine is
 * paused only while state is copied, not while it is written out. Reading checks the whole file
 * before the engine is changed.
 */
final class Checkpoints {

    private static final byte[] MAGIC = "LEATCKPT".getBytes(StandardCharsets.US_ASCII);
    private static final int VERSION = 1;
    private static final int MINIMUM = MAGIC.length + 4 + 4;

    private Checkpoints() {}

    /** Returns a checkpoint of {@code queries}, taken against {@code streams}. */
    static byte[] write(List<StreamDef> streams, List<CompiledQuery> queries) throws CheckpointException {
        for (CompiledQuery query : queries) {
            if (query.unsupported() != null) {
                throw new CheckpointException("C305", "query '" + query.sql() + "' uses " + query.unsupported()
                        + ", which cannot be checkpointed yet");
            }
        }
        CompiledQuery current = null;
        try {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            DataOutputStream out = new DataOutputStream(bytes);
            out.write(MAGIC);
            out.writeInt(VERSION);
            List<String> header = header(streams, queries);
            out.writeInt(header.size());
            for (String line : header) {
                Values.writeString(out, line);
            }
            for (CompiledQuery query : queries) {
                current = query;
                for (Stateful stage : query.stateful()) {
                    ByteArrayOutputStream state = new ByteArrayOutputStream();
                    stage.saveState(new DataOutputStream(state));
                    Values.writeString(out, stage.kind());
                    out.writeInt(state.size());
                    state.writeTo(out);
                }
            }
            out.flush();
            CRC32 crc = new CRC32();
            crc.update(bytes.toByteArray());
            out.writeInt((int) crc.getValue());
            out.flush();
            return bytes.toByteArray();
        } catch (ValueException e) {
            throw new CheckpointException("C303", "query '" + current.sql() + "': " + e.getMessage());
        } catch (IOException e) {
            throw new IllegalStateException("writing to memory failed", e);
        }
    }

    /** Checks {@code data} against {@code streams} and {@code queries}, then loads it into the queries. */
    static void read(byte[] data, List<StreamDef> streams, List<CompiledQuery> queries) throws CheckpointException {
        if (data.length < MINIMUM) {
            throw new CheckpointException("C302", "this is not a Leat checkpoint: it is only " + data.length + " bytes");
        }
        for (int i = 0; i < MAGIC.length; i++) {
            if (data[i] != MAGIC[i]) {
                throw new CheckpointException("C302", "this is not a Leat checkpoint: it does not start with its marker");
            }
        }
        int version = intAt(data, MAGIC.length);
        if (version != VERSION) {
            throw new CheckpointException("C302", "this checkpoint has format version " + version
                    + ", but this version of Leat reads version " + VERSION);
        }
        CRC32 crc = new CRC32();
        crc.update(data, 0, data.length - 4);
        if ((int) crc.getValue() != intAt(data, data.length - 4)) {
            throw new CheckpointException("C302", "the checkpoint is damaged: its checksum does not match");
        }
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(data, MAGIC.length + 4,
                data.length - MINIMUM));
        try {
            compareHeader(in, header(streams, queries));
            for (CompiledQuery query : queries) {
                for (Stateful stage : query.stateful()) {
                    loadSection(in, query, stage);
                }
            }
            if (in.available() != 0) {
                throw new CheckpointException("C302", "the checkpoint has " + in.available() + " unexpected bytes at the end");
            }
        } catch (ValueException e) {
            throw new CheckpointException(e.isMismatch() ? "C301" : "C302", e.getMessage());
        } catch (IOException e) {
            if (e instanceof CheckpointException c) {
                throw c;
            }
            throw new CheckpointException("C302", "the checkpoint is damaged or was written by a different version: "
                    + e.getMessage());
        }
    }

    private static void compareHeader(DataInputStream in, List<String> expected) throws IOException {
        int count = in.readInt();
        List<String> saved = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            saved.add(Values.readString(in));
        }
        for (int i = 0; i < Math.min(saved.size(), expected.size()); i++) {
            if (!saved.get(i).equals(expected.get(i))) {
                throw new CheckpointException("C301", "the checkpoint does not match this engine.\n  checkpoint: "
                        + saved.get(i) + "\n  this engine: " + expected.get(i));
            }
        }
        if (saved.size() != expected.size()) {
            boolean more = saved.size() > expected.size();
            String extra = more ? saved.get(expected.size()) : expected.get(saved.size());
            throw new CheckpointException("C301", "the checkpoint does not match this engine: "
                    + (more ? "the checkpoint has more streams or queries; the first one not in this engine is\n  "
                            : "this engine has more streams or queries; the first one not in the checkpoint is\n  ")
                    + extra);
        }
    }

    private static void loadSection(DataInputStream in, CompiledQuery query, Stateful stage) throws IOException {
        String kind = Values.readString(in);
        int length = in.readInt();
        if (!kind.equals(stage.kind()) || length < 0 || length > in.available()) {
            throw new CheckpointException("C302", "the state of query '" + query.sql() + "' is not laid out as this"
                    + " version of Leat expects (found '" + kind + "', expected '" + stage.kind() + "')");
        }
        byte[] state = new byte[length];
        in.readFully(state);
        DataInputStream section = new DataInputStream(new ByteArrayInputStream(state));
        stage.restoreState(section);
        if (section.available() != 0) {
            throw new CheckpointException("C302", "the state of query '" + query.sql() + "' has " + section.available()
                    + " bytes this version of Leat did not read");
        }
    }

    /**
     * Describes everything a restore must match: each stream, sorted by name, then each query's SQL
     * text as it was given. Batch size is left out because it never changes results.
     */
    private static List<String> header(List<StreamDef> streams, List<CompiledQuery> queries) {
        List<String> lines = new ArrayList<>();
        streams.stream().sorted(Comparator.comparing(StreamDef::name)).forEach(def -> lines.add(describe(def)));
        for (int i = 0; i < queries.size(); i++) {
            lines.add("query " + (i + 1) + ": " + queries.get(i).sql());
        }
        return lines;
    }

    private static String describe(StreamDef def) {
        StringBuilder sb = new StringBuilder("stream '").append(def.name()).append("': tick unit ")
                .append(def.tickUnit()).append(", default time column ")
                .append(def.defaultTimeColumn().orElse("none")).append(", slack ").append(def.ingest().slack())
                .append(", late policy ").append(def.ingest().latePolicy()).append(", columns [");
        Schema schema = def.schema();
        for (int c = 0; c < schema.size(); c++) {
            sb.append(c > 0 ? ", " : "").append(schema.name(c)).append(' ').append(schema.type(c));
            if (schema.isNullable(c)) {
                sb.append('?');
            }
            if (schema.type(c) == dev.leat.batch.ColumnType.OBJECT) {
                sb.append('(').append(schema.javaType(c).getName()).append(')');
            }
        }
        return sb.append(']').toString();
    }

    private static int intAt(byte[] data, int offset) {
        return (data[offset] & 0xff) << 24 | (data[offset + 1] & 0xff) << 16 | (data[offset + 2] & 0xff) << 8
                | (data[offset + 3] & 0xff);
    }
}
