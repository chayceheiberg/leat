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

/** Thrown by {@link Ingest} under {@link LatePolicy#FAIL} when a row arrives too late. */
public final class LateEventException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    /** Creates the exception for a row at {@code eventTime} that arrived behind {@code watermark}. */
    public LateEventException(long eventTime, long watermark) {
        super("event at time " + eventTime + " is behind watermark " + watermark);
    }
}
