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

import java.math.BigDecimal;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * An expression in the syntax tree. Parentheses are not represented; the tree shape carries the
 * grouping.
 */
public sealed interface Expr
        permits Expr.IntegerLiteral,
                Expr.DecimalLiteral,
                Expr.StringLiteral,
                Expr.BooleanLiteral,
                Expr.NullLiteral,
                DurationLiteral,
                Expr.ColumnRef,
                Expr.FunctionCall,
                Expr.Binary,
                Expr.Unary,
                Expr.Between,
                Expr.IsNull,
                Expr.Case {

    /**
     * An integer literal. Whether it is an {@code INT} or {@code LONG} is decided later.
     *
     * @param value the value, not negative (a leading minus is a {@link Unary})
     */
    record IntegerLiteral(long value) implements Expr {
        /** Checks the value is not negative. */
        public IntegerLiteral {
            if (value < 0) {
                throw new IllegalArgumentException("negative integer literal: " + value);
            }
        }
    }

    /**
     * A decimal literal such as {@code 2.5}.
     *
     * @param value the exact value, with the scale as written
     */
    record DecimalLiteral(BigDecimal value) implements Expr {
        /** Checks the value is present. */
        public DecimalLiteral {
            Objects.requireNonNull(value, "value");
        }
    }

    /**
     * A string literal.
     *
     * @param value the text, with quote escapes resolved
     */
    record StringLiteral(String value) implements Expr {
        /** Checks the value is present. */
        public StringLiteral {
            Objects.requireNonNull(value, "value");
        }
    }

    /**
     * {@code TRUE} or {@code FALSE}.
     *
     * @param value the value
     */
    record BooleanLiteral(boolean value) implements Expr {}

    /** The literal {@code NULL}. Its type is taken from the expression around it. */
    record NullLiteral() implements Expr {}

    /**
     * {@code operand IS NULL}, or {@code operand IS NOT NULL} when {@code negated}.
     *
     * @param operand the tested expression
     * @param negated true for {@code IS NOT NULL}
     */
    record IsNull(Expr operand, boolean negated) implements Expr {
        /** Checks the operand is present. */
        public IsNull {
            Objects.requireNonNull(operand, "operand");
        }
    }

    /**
     * A reference to a column: a dotted path such as {@code price}, {@code t.price} or
     * {@code t.venue.name}. Whether the first segment is a table alias or a record is not known
     * from the text, so the binder decides. It rewrites a reference to two segments, the alias and
     * the column's whole name (which may contain dots), and only then do {@link #qualifier()} and
     * {@link #name()} have their full meaning.
     *
     * @param path the segments, at least one
     */
    record ColumnRef(List<String> path) implements Expr {
        /** Copies the path and checks it is not empty. */
        public ColumnRef {
            path = List.copyOf(path);
            if (path.isEmpty()) {
                throw new IllegalArgumentException("empty column path");
            }
        }

        /** Returns the first segment if there are others after it. */
        public Optional<String> qualifier() {
            return path.size() == 1 ? Optional.empty() : Optional.of(path.get(0));
        }

        /** Returns the segments after the qualifier, joined by dots, or the only segment. */
        public String name() {
            return path.size() == 1 ? path.get(0) : String.join(".", path.subList(1, path.size()));
        }
    }

    /**
     * A function call, aggregate or scalar. The name is kept as written; deciding which functions
     * exist is left to later stages.
     *
     * @param name the function name as written
     * @param star true for {@code f(*)}, in which case {@code args} is empty
     * @param args the arguments
     */
    record FunctionCall(String name, boolean star, List<Expr> args) implements Expr {
        /** Copies the argument list. */
        public FunctionCall {
            Objects.requireNonNull(name, "name");
            args = List.copyOf(args);
            if (star && !args.isEmpty()) {
                throw new IllegalArgumentException("f(*) takes no other arguments");
            }
        }
    }

    /**
     * A binary operation.
     *
     * @param op the operator
     * @param left the left operand
     * @param right the right operand
     */
    record Binary(BinaryOp op, Expr left, Expr right) implements Expr {
        /** Checks the parts are present. */
        public Binary {
            Objects.requireNonNull(op, "op");
            Objects.requireNonNull(left, "left");
            Objects.requireNonNull(right, "right");
        }
    }

    /** A prefix operator. */
    enum UnaryOp {
        /** Arithmetic negation, {@code -x}. */
        NEGATE,
        /** Logical negation, {@code NOT x}. */
        NOT
    }

    /**
     * A prefix operation.
     *
     * @param op the operator
     * @param operand the operand
     */
    record Unary(UnaryOp op, Expr operand) implements Expr {
        /** Checks the parts are present. */
        public Unary {
            Objects.requireNonNull(op, "op");
            Objects.requireNonNull(operand, "operand");
        }
    }

    /**
     * {@code CASE WHEN condition THEN result ... [ELSE otherwise] END}, or, with an operand,
     * {@code CASE operand WHEN value THEN result ... [ELSE otherwise] END}.
     *
     * @param operand the value each {@code WHEN} is compared with, if written
     * @param whens the branches in order, at least one
     * @param otherwise the result when no branch applies, if written
     */
    record Case(Optional<Expr> operand, List<When> whens, Optional<Expr> otherwise) implements Expr {
        /** Copies the branches and checks there is at least one. */
        public Case {
            Objects.requireNonNull(operand, "operand");
            whens = List.copyOf(whens);
            if (whens.isEmpty()) {
                throw new IllegalArgumentException("CASE without WHEN");
            }
            Objects.requireNonNull(otherwise, "otherwise");
        }
    }

    /**
     * One branch of a {@link Case}.
     *
     * @param test the condition, or the value to compare the operand with
     * @param result the result if this branch is the first that applies
     */
    record When(Expr test, Expr result) {
        /** Checks the parts are present. */
        public When {
            Objects.requireNonNull(test, "test");
            Objects.requireNonNull(result, "result");
        }
    }

    /**
     * {@code value BETWEEN low AND high}.
     *
     * @param value the tested expression
     * @param low the lower bound
     * @param high the upper bound
     */
    record Between(Expr value, Expr low, Expr high) implements Expr {
        /** Checks the parts are present. */
        public Between {
            Objects.requireNonNull(value, "value");
            Objects.requireNonNull(low, "low");
            Objects.requireNonNull(high, "high");
        }
    }
}
