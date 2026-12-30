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

import dev.leat.batch.Batch;
import dev.leat.internal.sql.BinaryOp;
import java.util.List;

/** The kinds of {@link Node}. */
final class Nodes {

    private Nodes() {}

    /** A column of the batch being evaluated. */
    static final class Col extends Node {
        private final int index;
        private final SqlType type;
        private final boolean nullable;

        Col(int index, SqlType type) {
            this(index, type, false);
        }

        Col(int index, SqlType type, boolean nullable) {
            this.index = index;
            this.type = type;
            this.nullable = nullable;
        }

        @Override
        boolean nullable() {
            return nullable;
        }

        @Override
        boolean isNull(Batch b, int row) {
            return nullable && b.column(index).isNull(row);
        }

        int index() {
            return index;
        }

        @Override
        SqlType type() {
            return type;
        }

        @Override
        long evalLong(Batch b, int row) {
            return type == SqlType.INT ? b.intColumn(index).values()[row] : b.longColumn(index).values()[row];
        }

        @Override
        double evalDouble(Batch b, int row) {
            return type == SqlType.DOUBLE ? b.doubleColumn(index).values()[row] : (double) evalLong(b, row);
        }

        @Override
        boolean evalBool(Batch b, int row) {
            return b.booleanColumn(index).values()[row];
        }

        @Override
        Object evalObj(Batch b, int row) {
            return b.objectColumn(index).values()[row];
        }
    }

    /** A literal. */
    static final class Const extends Node {
        private final SqlType type;
        private final long longValue;
        private final double doubleValue;
        private final boolean boolValue;
        private final Object objValue;

        private Const(SqlType type, long l, double d, boolean z, Object o) {
            this.type = type;
            this.longValue = l;
            this.doubleValue = d;
            this.boolValue = z;
            this.objValue = o;
        }

        static Const ofLong(SqlType type, long v) {
            return new Const(type, v, 0, false, null);
        }

        static Const ofDouble(double v) {
            return new Const(SqlType.DOUBLE, 0, v, false, null);
        }

        static Const ofBool(boolean v) {
            return new Const(SqlType.BOOLEAN, 0, 0, v, null);
        }

        static Const ofString(String v) {
            return new Const(SqlType.STRING, 0, 0, false, v);
        }

        @Override
        SqlType type() {
            return type;
        }

        @Override
        long evalLong(Batch b, int row) {
            return longValue;
        }

        @Override
        double evalDouble(Batch b, int row) {
            return type == SqlType.DOUBLE ? doubleValue : (double) longValue;
        }

        @Override
        boolean evalBool(Batch b, int row) {
            return boolValue;
        }

        @Override
        Object evalObj(Batch b, int row) {
            return objValue;
        }
    }

    /** {@code + - * / %} on numbers, and on timestamps and intervals. A zero divisor fails the query. */
    static final class Arith extends Node {
        private final BinaryOp op;
        private final Node left;
        private final Node right;
        private final SqlType type;

        Arith(BinaryOp op, Node left, Node right, SqlType type) {
            this.op = op;
            this.left = left;
            this.right = right;
            this.type = type;
        }

        @Override
        boolean nullable() {
            return left.nullable() || right.nullable();
        }

        @Override
        boolean isNull(Batch b, int row) {
            return left.isNull(b, row) || right.isNull(b, row);
        }

        @Override
        SqlType type() {
            return type;
        }

        @Override
        long evalLong(Batch b, int row) {
            long x = left.evalLong(b, row);
            long y = right.evalLong(b, row);
            long r = switch (op) {
                case ADD -> x + y;
                case SUB -> x - y;
                case MUL -> x * y;
                case DIV -> {
                    if (y == 0) {
                        throw new QueryRuntimeException("division by zero");
                    }
                    yield x / y;
                }
                case MOD -> {
                    if (y == 0) {
                        throw new QueryRuntimeException("modulo by zero");
                    }
                    yield x % y;
                }
                default -> throw new IllegalStateException("not arithmetic: " + op);
            };
            return type == SqlType.INT ? (int) r : r;
        }

        @Override
        double evalDouble(Batch b, int row) {
            if (type != SqlType.DOUBLE) {
                return (double) evalLong(b, row);
            }
            double x = left.evalDouble(b, row);
            double y = right.evalDouble(b, row);
            return switch (op) {
                case ADD -> x + y;
                case SUB -> x - y;
                case MUL -> x * y;
                case DIV -> {
                    if (y == 0.0) {
                        throw new QueryRuntimeException("division by zero");
                    }
                    yield x / y;
                }
                default -> throw new IllegalStateException("not arithmetic on doubles: " + op);
            };
        }
    }

    /** Unary minus. */
    static final class Negate extends Node {
        private final Node operand;

        Negate(Node operand) {
            this.operand = operand;
        }

        @Override
        boolean nullable() {
            return operand.nullable();
        }

        @Override
        boolean isNull(Batch b, int row) {
            return operand.isNull(b, row);
        }

        @Override
        SqlType type() {
            return operand.type();
        }

        @Override
        long evalLong(Batch b, int row) {
            long v = -operand.evalLong(b, row);
            return operand.type() == SqlType.INT ? (int) v : v;
        }

        @Override
        double evalDouble(Batch b, int row) {
            return operand.type() == SqlType.DOUBLE ? -operand.evalDouble(b, row) : (double) evalLong(b, row);
        }
    }

    /** {@code ABS(x)}. */
    static final class Abs extends Node {
        private final Node operand;

        Abs(Node operand) {
            this.operand = operand;
        }

        @Override
        boolean nullable() {
            return operand.nullable();
        }

        @Override
        boolean isNull(Batch b, int row) {
            return operand.isNull(b, row);
        }

        @Override
        SqlType type() {
            return operand.type();
        }

        @Override
        long evalLong(Batch b, int row) {
            long v = operand.evalLong(b, row);
            long r = v < 0 ? -v : v;
            return operand.type() == SqlType.INT ? (int) r : r;
        }

        @Override
        double evalDouble(Batch b, int row) {
            return operand.type() == SqlType.DOUBLE ? Math.abs(operand.evalDouble(b, row)) : (double) evalLong(b, row);
        }
    }

    /** How a comparison reads its operands. */
    enum CompareMode { DOUBLE, LONG, STRING, BOOLEAN }

    /** {@code = <> < <= > >=}. */
    static final class Compare extends Node {
        private final BinaryOp op;
        private final Node left;
        private final Node right;
        private final CompareMode mode;

        Compare(BinaryOp op, Node left, Node right, CompareMode mode) {
            this.op = op;
            this.left = left;
            this.right = right;
            this.mode = mode;
        }

        @Override
        boolean nullable() {
            return left.nullable() || right.nullable();
        }

        @Override
        boolean isNull(Batch b, int row) {
            return left.isNull(b, row) || right.isNull(b, row);
        }

        @Override
        SqlType type() {
            return SqlType.BOOLEAN;
        }

        @Override
        boolean evalBool(Batch b, int row) {
            if (mode == CompareMode.DOUBLE) {
                // Compared with the operators, not Double.compare, which orders -0.0 before 0.0.
                double x = left.evalDouble(b, row);
                double y = right.evalDouble(b, row);
                return switch (op) {
                    case EQ -> x == y;
                    case NE -> x != y;
                    case LT -> x < y;
                    case LE -> x <= y;
                    case GT -> x > y;
                    case GE -> x >= y;
                    default -> throw new IllegalStateException("not a comparison: " + op);
                };
            }
            int c = switch (mode) {
                case LONG -> Long.compare(left.evalLong(b, row), right.evalLong(b, row));
                case STRING -> ((String) left.evalObj(b, row)).compareTo((String) right.evalObj(b, row));
                case BOOLEAN -> Boolean.compare(left.evalBool(b, row), right.evalBool(b, row));
                default -> throw new IllegalStateException();
            };
            return switch (op) {
                case EQ -> c == 0;
                case NE -> c != 0;
                case LT -> c < 0;
                case LE -> c <= 0;
                case GT -> c > 0;
                case GE -> c >= 0;
                default -> throw new IllegalStateException("not a comparison: " + op);
            };
        }
    }

    /** {@code AND} and {@code OR}. Both sides may be evaluated; no short circuit is promised. */
    static final class Logic extends Node {
        private final boolean and;
        private final Node left;
        private final Node right;

        private final boolean nullable;

        Logic(boolean and, Node left, Node right) {
            this.and = and;
            this.left = left;
            this.right = right;
            this.nullable = left.nullable() || right.nullable();
        }

        @Override
        SqlType type() {
            return SqlType.BOOLEAN;
        }

        @Override
        boolean nullable() {
            return nullable;
        }

        @Override
        boolean isNull(Batch b, int row) {
            return nullable && tri(b, row) == UNKNOWN;
        }

        @Override
        boolean evalBool(Batch b, int row) {
            if (nullable) {
                return tri(b, row) == TRUE;
            }
            boolean l = left.evalBool(b, row);
            boolean r = right.evalBool(b, row);
            return and ? l && r : l || r;
        }

        /** Three-valued AND and OR: false beats unknown in AND, and true beats unknown in OR. */
        @Override
        int tri(Batch b, int row) {
            int l = left.tri(b, row);
            int r = right.tri(b, row);
            if (and) {
                return l == FALSE || r == FALSE ? FALSE : l == UNKNOWN || r == UNKNOWN ? UNKNOWN : TRUE;
            }
            return l == TRUE || r == TRUE ? TRUE : l == UNKNOWN || r == UNKNOWN ? UNKNOWN : FALSE;
        }
    }

    /** {@code NOT}. */
    static final class Not extends Node {
        private final Node operand;

        Not(Node operand) {
            this.operand = operand;
        }

        @Override
        SqlType type() {
            return SqlType.BOOLEAN;
        }

        @Override
        boolean nullable() {
            return operand.nullable();
        }

        @Override
        boolean isNull(Batch b, int row) {
            return operand.isNull(b, row);
        }

        @Override
        boolean evalBool(Batch b, int row) {
            return !operand.evalBool(b, row);
        }
    }

    /** The literal {@code NULL}, typed by the expression it appears in. It is null for every row. */
    static final class NullConst extends Node {
        private final SqlType type;

        NullConst(SqlType type) {
            this.type = type;
        }

        @Override
        SqlType type() {
            return type;
        }

        @Override
        boolean nullable() {
            return true;
        }

        @Override
        boolean isNull(Batch b, int row) {
            return true;
        }
    }

    /** {@code x IS NULL} and {@code x IS NOT NULL}. Never null itself. */
    static final class IsNull extends Node {
        private final Node operand;
        private final boolean negated;

        IsNull(Node operand, boolean negated) {
            this.operand = operand;
            this.negated = negated;
        }

        @Override
        SqlType type() {
            return SqlType.BOOLEAN;
        }

        @Override
        boolean evalBool(Batch b, int row) {
            boolean isNull = operand.nullable() && operand.isNull(b, row);
            return isNull != negated;
        }
    }

    /**
     * {@code CASE}: the result of the first branch whose condition is true, or else {@code otherwise}.
     * Conditions after that one, and the other results, are not computed, so a condition can guard a
     * result that would fail.
     */
    static final class Case extends Node {
        private final List<Node> conditions;
        private final List<Node> results;
        private final Node otherwise;
        private final SqlType type;
        private final boolean nullable;

        Case(List<Node> conditions, List<Node> results, Node otherwise, SqlType type) {
            this.conditions = List.copyOf(conditions);
            this.results = List.copyOf(results);
            this.otherwise = otherwise;
            this.type = type;
            boolean any = otherwise.nullable();
            for (Node r : results) {
                any |= r.nullable();
            }
            this.nullable = any;
        }

        @Override
        SqlType type() {
            return type;
        }

        @Override
        boolean nullable() {
            return nullable;
        }

        /** Returns the result that applies to {@code row}. */
        private Node chosen(Batch b, int row) {
            for (int i = 0; i < conditions.size(); i++) {
                if (conditions.get(i).isTrue(b, row)) {
                    return results.get(i);
                }
            }
            return otherwise;
        }

        @Override
        boolean isNull(Batch b, int row) {
            Node result = chosen(b, row);
            return result.nullable() && result.isNull(b, row);
        }

        @Override
        long evalLong(Batch b, int row) {
            return chosen(b, row).evalLong(b, row);
        }

        @Override
        double evalDouble(Batch b, int row) {
            return chosen(b, row).evalDouble(b, row);
        }

        @Override
        boolean evalBool(Batch b, int row) {
            return chosen(b, row).evalBool(b, row);
        }

        @Override
        Object evalObj(Batch b, int row) {
            return chosen(b, row).evalObj(b, row);
        }
    }

    /** {@code COALESCE(a, b, ...)}: the first argument that is not null. Null only if all of them are. */
    static final class Coalesce extends Node {
        private final List<Node> args;
        private final SqlType type;
        private final boolean nullable;

        Coalesce(List<Node> args, SqlType type) {
            this.args = List.copyOf(args);
            this.type = type;
            boolean all = true;
            for (Node a : args) {
                all &= a.nullable();
            }
            this.nullable = all;
        }

        @Override
        SqlType type() {
            return type;
        }

        @Override
        boolean nullable() {
            return nullable;
        }

        /** Returns the first argument that is not null for {@code row}, or null if there is none. */
        private Node first(Batch b, int row) {
            for (Node a : args) {
                if (!a.nullable() || !a.isNull(b, row)) {
                    return a;
                }
            }
            return null;
        }

        @Override
        boolean isNull(Batch b, int row) {
            return first(b, row) == null;
        }

        @Override
        long evalLong(Batch b, int row) {
            return first(b, row).evalLong(b, row);
        }

        @Override
        double evalDouble(Batch b, int row) {
            return first(b, row).evalDouble(b, row);
        }

        @Override
        boolean evalBool(Batch b, int row) {
            return first(b, row).evalBool(b, row);
        }

        @Override
        Object evalObj(Batch b, int row) {
            return first(b, row).evalObj(b, row);
        }
    }
}
