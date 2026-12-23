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
package dev.leat.ingest;

/** What {@link Ingest} does with a row that arrives behind the watermark it has already promised. */
public enum LatePolicy {
    /** Discard the row and count it. See {@link Ingest#lateCount()}. */
    DROP,
    /** Throw a {@link LateEventException}. */
    FAIL,
    /**
     * Send the row to the receiver given to {@link Ingest#lateOutput}, as a one-tick interval with
     * its original payload, and count it. The receiver is required.
     */
    SIDE_OUTPUT
}
