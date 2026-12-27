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

import java.io.IOException;

/**
 * A checkpoint could not be written or restored. The code says why:
 *
 * <ul>
 *   <li>{@code C301}: the checkpoint does not match this engine. A stream, a setting or a query
 *       differs, and the message shows the first difference.
 *   <li>{@code C302}: the data is not a checkpoint, is damaged, or was written in a format this
 *       version cannot read.
 *   <li>{@code C303}: a value cannot be saved because its class is not one a checkpoint supports.
 *   <li>{@code C304}: the engine already received data or was already restored, so it cannot be
 *       restored.
 *   <li>{@code C305}: a query uses an operator that cannot be checkpointed yet.
 * </ul>
 */
public final class CheckpointException extends IOException {

    private static final long serialVersionUID = 1L;

    private final String code;

    CheckpointException(String code, String detail) {
        super(code + ": " + detail);
        this.code = code;
    }

    /** Returns the error code, such as {@code C301}. */
    public String code() {
        return code;
    }
}
