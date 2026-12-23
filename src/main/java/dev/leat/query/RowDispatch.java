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

import dev.leat.batch.Batch;
import dev.leat.operator.Receiver;
import dev.leat.time.EventKind;

/**
 * Turns batches into calls on a {@link RowHandler}: skips filtered rows, sends watermark rows to
 * {@code onWatermark}, and releases every batch when done, even if the handler throws. This is the
 * one place where callers' results meet batch ownership.
 */
final class RowDispatch implements Receiver {

    private final RowHandler handler;
    private Row row;

    RowDispatch(RowHandler handler) {
        if (handler == null) {
            throw new IllegalArgumentException("a row handler is required");
        }
        this.handler = handler;
    }

    @Override
    public void onBatch(Batch batch) {
        try {
            if (row == null) {
                row = new Row(batch.schema());
            }
            for (int i = 0; i < batch.count(); i++) {
                if (batch.filtered().get(i)) {
                    continue;
                }
                if (batch.kind(i) == EventKind.WATERMARK) {
                    handler.onWatermark(batch.syncTimes()[i]);
                    continue;
                }
                row.at(batch, i);
                try {
                    handler.onRow(row);
                } finally {
                    row.detach();
                }
            }
        } finally {
            batch.release();
        }
    }
}
