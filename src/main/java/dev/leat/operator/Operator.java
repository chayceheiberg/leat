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
package dev.leat.operator;

/**
 * Base class for an operator with one input: it receives batches and passes results to one
 * downstream receiver.
 *
 * <p>Operators are push-based. An operator is driven by its upstream calling {@link #onBatch}, and
 * calls {@link #emit} to send output on. An operator instance is used by one thread at a time.
 */
public abstract class Operator extends Emitter implements Receiver {

    /** For subclasses. */
    protected Operator() {}
}
