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
package dev.leat.time;

/** How an event relates to time. */
public enum EventKind {
    /** A payload valid over a complete interval whose end is known. */
    INTERVAL,
    /** Marks the moment a payload becomes valid; its end is not yet known. */
    START,
    /** Marks the moment a previously started payload stops being valid. */
    END,
    /** Carries no payload; only advances time. See {@link Punctuation}. */
    PUNCTUATION
}
