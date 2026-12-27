# Checkpointing: design

Status: proposal. Nothing here is implemented.

A checkpoint saves the state of every running query to a stream the caller provides, so that a restarted process can continue from that point instead of from the beginning of time.

## Goals and non-goals

Goals:

- **Manual only.** The caller decides when to checkpoint. There is no timer, interval or built-in storage.
- **Exact match.** A checkpoint restores only into an engine with the same streams, settings and queries, character for character. Anything else is refused.
- **Same results.** Restoring and replaying the input that followed the checkpoint produces the same results an uninterrupted run would have produced after that point.
- **No dependencies.** The jar stays dependency-free, so the format is written by hand.

Non-goals for the first version:

- Automatic or periodic checkpoints.
- Incremental or asynchronous snapshots. Checkpointing pauses the engine briefly.
- Restoring into changed queries, or across Leat versions.
- Exactly-once delivery end to end (see the next section).

## The contract

Leat does not own the event source, so it cannot rewind it. The caller does that. The intended use:

1. Call `engine.checkpoint(out)` and, together with it, record the position in the source up to which events have been pushed (a Kafka offset, a file position, a sequence number).
2. After a crash, build a new engine with the same streams and queries, attach the result callbacks, and call `engine.restore(in)`.
3. Rewind the source to the recorded position and push from there.

What the caller gets:

- **State:** after restore, every window, session, join store and reorder buffer is as it was at the checkpoint.
- **Results before the checkpoint** are not delivered again.
- **Results between the checkpoint and the crash** were delivered once before the crash and are delivered again on replay. Downstream sees at-least-once delivery. Results are deterministic, so a consumer that keys on `(window_start, group key)` can de-duplicate. Leat does not do that itself.

Exactness depends on the caller's record of the position matching what the engine had received. This is covered under "The cut" below.

## API

```java
// On Engine
public void checkpoint(OutputStream out) throws IOException;
public void restore(InputStream in) throws IOException;
```

- `checkpoint` writes everything and returns. It does not close the stream.
- `restore` must be called on an engine whose streams are registered and whose queries are added, in the same order as when the checkpoint was taken, and before any data is pushed. Result and late-row callbacks are attached by the caller as usual and are not part of the checkpoint.
- Both throw `CheckpointException`, a new exception that extends `IOException` and carries a stable `code()`, like the existing exceptions.

Proposed codes, in a new `C3xx` family, documented in `docs/language.md` next to the others:

| Code | Meaning |
|---|---|
| C301 | The checkpoint does not match this engine: a stream, setting or query differs. The message names the first difference. |
| C302 | The data is not a checkpoint, is corrupt (checksum), or has an unsupported format version. |
| C303 | A value cannot be saved: an `OBJECT` column holds a class outside the supported set. The message names the column and the class. |
| C304 | `restore` was called on an engine that already received data or already restored. |

## What is saved

| Component | State |
|---|---|
| Ingest, per query | Rows in the reorder buffer, highest event time seen, source and last-emitted watermarks, late-row count |
| Tumbling and hopping aggregates | For each open window, for each group in insertion order: the group key and the running totals; input and output watermarks |
| Session aggregate | Open sessions, sessions closed and waiting to be emitted, the sequence counter, watermarks |
| Temporal join | Stored rows of both sides, queued input batches, last watermark |
| Union | Buffered batches and per-input watermarks |
| Select, Where | Nothing |

Not saved: result callbacks, thread and timer settings (`maxDelay`), and batch pools. Batch boundaries never affect results, so rows are written and restored as rows and may be regrouped into different batches.

Order matters in two places. Groups within a window are emitted in insertion order, so they are written and rebuilt in that order. Sessions are emitted by a priority queue that breaks ties with a sequence number, so the counter is saved.

### Checking the match

The checkpoint begins with a header that records, for each registered stream, the name, schema, tick unit and ingest settings (slack, late policy, batch size, default time column), and for each query, in order, the SQL text exactly as given to `engine.query`. On restore every item is compared. The first difference raises C301 with both values in the message, for example the two SQL strings.

Comparing the SQL text and not a hash lets the error say what changed. Whitespace and keyword case count as changes. That is deliberate: it is the simplest rule to explain, and it errs on the side of refusing.

`Engine.query` does not keep the SQL string today, so the first step adds that: each compiled query holds the text it was built from.

**Alternative considered: compare the parsed form.** Leat has a `SqlFormatter` that prints a parsed query in a canonical layout. Saving and comparing that text would ignore whitespace and keyword case while still catching any change in meaning, so reformatting a query in source code would not invalidate a checkpoint. It is a small change, and it can be adopted later without changing the rest of the design, because only the header text would differ. It is not the first-version rule because it is harder to state ("the same query, ignoring layout") and the point at which two queries count as equal would have to be tested and documented.

**Query text is stored in the file.** A literal in a query, such as a customer ID in a `WHERE`, is written to the checkpoint along with the state, and the state itself holds event values and group keys. A checkpoint should be protected like the data it summarises. Leat does not encrypt it. The user guide section will say so.

## Format

A single binary stream, written with `DataOutputStream`:

```
magic "LEATCKPT", format version (int)
header   : streams, queries (as above)
sections : one per query, in order, then one per operator in plan order,
           each as  [kind (byte), length (int), payload]
trailer  : CRC-32 of everything before it
```

- **Length-prefixed sections** let the reader check that each operator consumed exactly its payload, which catches a mismatch between writer and reader early.
- **Primitive state** (counts, sums, watermarks) is written as it is.
- **Group keys and `OBJECT` values** are written with a one-byte type tag. Anything outside the supported set below raises C303 at checkpoint time, not at restore time, so a problem is found while the process is still healthy.
- Operators implement a small internal interface to write and read their state (names to be settled in the code). It stays in `dev.leat.internal`, outside the supported API.
- The format version is 1. Until Leat reaches 1.0, a checkpoint is only guaranteed to restore under the same Leat version that wrote it. The version field exists so that a later release can say so clearly and not misread the data.

### Supported `OBJECT` types

Rows are saved whole, so the types matter beyond group keys: the reorder buffer and the join stores hold every column of every buffered row, whether or not a query uses it. A stream with an unsupported column type could therefore not be checkpointed whenever those hold rows.

The supported set is fixed and each type has one encoding that does not change within a format version:

- `null` (always allowed), `String`, `Long`, `Integer`, `Double`, `Boolean`
- `Instant`, `Duration`, `LocalDate`, `LocalDateTime`
- `UUID`, `BigDecimal`, `BigInteger`
- enums, saved by constant name, so restoring a name that no longer exists fails with C301
- `byte[]`
- records, including records nested in records (see below)

A restored value must be `equals` and `hashCode`-equal to the original, because group keys and join keys depend on it. Every type above satisfies that.

Any other class raises C303. There are no caller-supplied codecs, now or planned: a checkpoint only holds types whose encoding Leat defines and tests. A stream with a column of another class cannot be checkpointed, and the fix is to convert the value to one of the types above when the event is written. The C303 message says this. New types may be added to the set in later versions.

**Records as values.** A record in an `OBJECT` column is written as its components in order, recursively, where every leaf is one of the other supported types or another record, and it is rebuilt on restore. A record's `equals` and `hashCode` come from its components, so restored values compare equal.

- **Class matching:** the record class is the one the stream's schema already names, so a restore into an engine with a different class fails the ordinary schema match (C301). Nested record classes are found from the components of that class, and their names and component types are written into the header and compared too, so a changed nested record is also C301.
- **Null components:** allowed, written as a null tag. A record value that is itself null is also allowed.
- **Unsupported components:** a component of an unsupported class makes the whole value unsupported, and C303 names the path, for example `Trade.venue.address`.
- **Access:** reading private records, and records in modules that do not open to Leat, needs the same reflective access `Schema.of` already uses. The failure for a record Leat cannot read is a clear C303, not an `IllegalAccessException`.
- **Depth:** nesting is followed to any depth, and a record that refers to itself (directly or through another record) cannot be written and is rejected with C303 at checkpoint time.
- **Not flattened:** the record stays one opaque value in SQL, as today. This changes how it is saved, not how queries see it.

Classes that are not records stay unsupported.

## The cut: getting a consistent snapshot

Everything the engine does runs synchronously inside `Engine.push`, under the engine lock, on whichever thread pushed. While that lock is held, no operator is mid-batch and no result is being delivered. That makes the lock the natural place to snapshot.

Two things sit outside it:

- **Row writers** hold partial batches under their own locks. `RowWriter` and `Engine` already deal with this on `close()`: flush the writers first without holding the engine lock (lock order is writer, then engine), then take the engine lock.
- **The `maxDelay` timer** pushes through the engine, so it simply waits for the lock.

`checkpoint` therefore does the same as `close()` up to the point of closing: flush every writer, take the engine lock, write all state, release. Flushing changes batch boundaries only, which never affects results.

**What a checkpoint contains:** every row whose `append()` returned before `checkpoint` was called, from the calling thread's point of view, plus, if feeding threads keep running, an unspecified subset of rows appended concurrently. Rows that miss the cut stay in their writers and are pushed after the checkpoint.

For the recorded source position to be exact, there must be no concurrent feeding. Either call `checkpoint` from the thread that feeds the engine, or pause the feeders around the call. This is documented as a requirement. Making it exact under concurrency would need a snapshot of writer buffers or sequence numbers per writer. That is possible later and is not part of the first version.

**Cost:** writers block for as long as the state takes to write. State size is roughly open windows times keys, so a query with 100,000 open groups may pause for a noticeable time. The benchmark harness (`docs/benchmarks.md`) will get a case that measures the pause at 1,000 and 100,000 keys, so the cost is known before it is promised.

## Restore

`restore` checks that the engine is fresh (C304), reads and verifies the checksum first, then the header (C301), then fills each operator. It reads the whole stream and verifies the CRC before changing any engine state, so a corrupt file leaves the engine untouched.

Output watermarks are restored with the state. That prevents a restored operator from emitting a watermark it had already emitted.

## Testing

The main test is an equivalence check that works for every operator:

1. Run a query over a generated stream and record all results. This is the reference.
2. Run it again to a chosen split point, checkpoint, discard the engine, build a new one, restore, push the remainder, and record results.
3. Require: results before the split plus results after restore equal the reference exactly, in order.

Variants:

- Random split points, including the first and last event and points right on a window boundary.
- Every operator: filter, tumble, hop, session, join, union, disorder with slack, late rows with each policy, nullable columns, null group keys.
- Several checkpoints in a row, and a checkpoint of a restored engine.
- Records: flat and nested records, records with null components, a null record, a record in a group key and in a join key, a changed nested record class (C301), an unsupported component with its path in the message (C303), and a self-referencing record (C303).
- Mismatch cases for each C301 difference, corrupt bytes and truncation for C302, an unsupported value for C303, and a non-fresh engine for C304.
- Corrupt input leaves the engine usable and unchanged.
- A feeding thread and the `maxDelay` timer running during checkpoint, with the feeders paused as required, to check for deadlocks.

As with other tests in this project, each rule is checked by temporarily breaking the code and confirming a test fails.

## Plan

1. Format, `CheckpointException`, the `Engine` API, header matching, the supported value types including records and nested records, and state for ingest and the tumbling aggregate, with the equivalence test run over streams that carry records.
2. Hopping and session aggregates.
3. Temporal join and union.
4. Pause-time benchmark, user guide section and error codes in the language reference.

Each step is its own pull request, and each ends with the build and coverage floor passing.

## Open questions

- **Concurrent feeding.** Is documenting "pause the feeders" enough for the first version, or is an exact cut under concurrency needed?
- **Cross-version restore.** Only the same version is guaranteed before 1.0. Should the format be stable from the first release instead?
