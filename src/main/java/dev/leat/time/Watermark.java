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

/**
 * A promise that no later event will have a sync time earlier than {@code time}.
 *
 * <p>Operators use watermarks to know when results up to {@code time} are final, so they can
 * emit output and release state.
 *
 * <p>In a batch, a watermark is an ordinary row of kind {@link EventKind#WATERMARK} with no
 * payload, so it flows through the same pipeline as events. This record is its standalone form.
 *
 * @param time the sync time up to which the stream is complete
 */
public record Watermark(long time) {

    /** Returns true if an event with the given sync time would break this promise. */
    public boolean isViolatedBy(long syncTime) {
        return syncTime < time;
    }

    /** Returns the stronger of this and another watermark. */
    public Watermark max(Watermark other) {
        return time >= other.time ? this : other;
    }
}
