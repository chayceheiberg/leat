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

import java.util.List;

/** The select list of a query. */
public sealed interface Projection {

    /** {@code *}: every column of the source. */
    record Star() implements Projection {}

    /** One entry of an explicit select list. */
    sealed interface Item permits SelectItem, RecordStar {}

    /**
     * {@code path.*}: every column of one nested record.
     *
     * @param path the segments before the star, at least one
     */
    record RecordStar(List<String> path) implements Item {
        /** Copies the path and checks it is not empty. */
        public RecordStar {
            path = List.copyOf(path);
            if (path.isEmpty()) {
                throw new IllegalArgumentException("empty record path");
            }
        }
    }

    /**
     * An explicit list of items.
     *
     * @param items the items, at least one
     */
    record Items(List<Item> items) implements Projection {
        /** Copies the list and checks it is not empty. */
        public Items {
            items = List.copyOf(items);
            if (items.isEmpty()) {
                throw new IllegalArgumentException("empty select list");
            }
        }
    }
}
