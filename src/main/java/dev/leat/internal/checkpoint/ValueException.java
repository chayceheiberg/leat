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
package dev.leat.internal.checkpoint;

import java.io.IOException;

/**
 * A value could not be written to a checkpoint, or a saved value could not be rebuilt.
 */
public final class ValueException extends IOException {

    private static final long serialVersionUID = 1L;

    private final boolean mismatch;

    /**
     * Creates the exception.
     *
     * @param mismatch true if the data is sound but does not fit this program, such as an enum
     *     constant that no longer exists, and false if the value cannot be saved or the data is damaged
     */
    public ValueException(String message, boolean mismatch) {
        super(message);
        this.mismatch = mismatch;
    }

    /** Returns true if the data is sound but does not fit this program. */
    public boolean isMismatch() {
        return mismatch;
    }
}
