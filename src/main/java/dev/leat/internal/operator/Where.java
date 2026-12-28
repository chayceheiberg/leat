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
import dev.leat.batch.BitVector;
import dev.leat.operator.Operator;
import dev.leat.time.EventKind;

/**
 * Keeps the rows that satisfy a predicate and filters out the rest.
 *
 * <p>Filtering sets bits in the batch's bit vector; no data is copied or moved. Rows that were
 * already filtered out upstream are not tested again. Watermark rows are never filtered, because
 * downstream operators need them to make progress. A batch whose rows are all filtered out is not
 * forwarded; it is released instead.
 */
public final class Where extends Operator {

    private static final byte WATERMARK = (byte) EventKind.WATERMARK.ordinal();

    private final RowPredicate predicate;
    private final RowErrors errors;

    /** Creates a filter that keeps the rows for which {@code predicate} is true. */
    public Where(RowPredicate predicate) {
        this(predicate, RowErrors.FAIL);
    }

    /** Like {@link #Where(RowPredicate)}, and asks {@code errors} about rows the predicate throws for. */
    public Where(RowPredicate predicate, RowErrors errors) {
        this.predicate = predicate;
        this.errors = errors;
    }

    @Override
    public void onBatch(Batch batch) {
        BitVector filtered = batch.filtered();
        byte[] kinds = batch.kinds();
        int count = batch.count();
        for (int row = filtered.nextClear(0); row >= 0 && row < count; row = filtered.nextClear(row + 1)) {
            if (kinds[row] != WATERMARK && !keep(batch, row)) {
                filtered.set(row);
            }
        }
        if (filtered.cardinality() < count) {
            emit(batch);
        } else {
            batch.release();
        }
    }

    private boolean keep(Batch batch, int row) {
        try {
            return predicate.test(batch, row);
        } catch (RuntimeException e) {
            if (errors.skip(batch, row, e)) {
                return false;
            }
            throw e;
        }
    }
}
