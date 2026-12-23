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

package dev.leat.internal.sql;

import java.util.Objects;

/** A window in a {@code GROUP BY} clause. */
public sealed interface Window {

    /**
     * {@code TUMBLE(size)}.
     *
     * @param size the window length
     */
    record Tumble(DurationLiteral size) implements Window {
        /** Checks the size is present. */
        public Tumble {
            Objects.requireNonNull(size, "size");
        }
    }

    /**
     * {@code HOP(size, slide)}.
     *
     * @param size the window length
     * @param slide the distance between window starts
     */
    record Hop(DurationLiteral size, DurationLiteral slide) implements Window {
        /** Checks the parts are present. */
        public Hop {
            Objects.requireNonNull(size, "size");
            Objects.requireNonNull(slide, "slide");
        }
    }

    /**
     * {@code SESSION(gap)}.
     *
     * @param gap the inactivity gap that ends a session
     */
    record Session(DurationLiteral gap) implements Window {
        /** Checks the gap is present. */
        public Session {
            Objects.requireNonNull(gap, "gap");
        }
    }
}
