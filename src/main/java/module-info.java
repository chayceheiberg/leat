/**
 * Leat: a temporal, columnar stream processing library.
 *
 * <p>Most programs need only {@code dev.leat.query} ({@code Engine}, {@code StreamDef}, {@code Row})
 * plus {@code dev.leat.batch.Schema} and the settings in {@code dev.leat.ingest}. The other exported
 * packages, {@code dev.leat.batch}'s batches and columns, {@code dev.leat.operator} and
 * {@code dev.leat.time}, are the advanced API for pushing raw batches. Packages under
 * {@code dev.leat.internal} are not exported and not part of the supported API.
 */
module dev.leat {
    exports dev.leat.batch;
    exports dev.leat.ingest;
    exports dev.leat.operator;
    exports dev.leat.query;
    exports dev.leat.time;
}
