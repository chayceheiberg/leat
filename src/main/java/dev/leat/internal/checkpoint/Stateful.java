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

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

/**
 * A stage of a running query that holds state a checkpoint must save. A query lists its stateful
 * stages in a fixed order, and a checkpoint stores one section for each.
 */
public interface Stateful {

    /** Returns a short name for the kind of state, stored with the section to catch a mismatch. */
    String kind();

    /** Writes everything needed to rebuild this stage's state. */
    void saveState(DataOutput out) throws IOException;

    /** Replaces this stage's state, which must be the initial state, with what {@link #saveState} wrote. */
    void restoreState(DataInput in) throws IOException;
}
