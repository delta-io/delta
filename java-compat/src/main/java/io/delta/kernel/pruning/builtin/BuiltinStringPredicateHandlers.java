/*
 * Copyright (2026) The Delta Lake Project Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.delta.kernel.pruning.builtin;

import io.delta.kernel.pruning.EvalMode;
import io.delta.kernel.pruning.OpaqueEvalHandler;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.StructVector;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Built-in {@link OpaqueEvalHandler}s for the standard SQL string predicates the
 * Rust kernel FFI has no native operator for: {@code STARTS_WITH},
 * {@code ENDS_WITH}, {@code CONTAINS}, {@code LIKE}. These let
 * {@link io.delta.kernel.visitor.expressions.KernelExpressionVisitor#INSTANCE} push
 * those predicates to the kernel as opaque nodes that evaluate engine-side.
 *
 * <p>{@code STARTS_WITH} prunes files on min/max stats (a prefix maps to a byte range);
 * the suffix/substring/regex ops can't prune on min/max, so in stats mode they
 * abstain (keep every file) and only do real per-row evaluation in row mode.
 *
 * <p>All comparisons use unsigned-byte lexicographic order to match the
 * kernel's UTF-8 stats ordering rather than Java's UTF-16
 * {@link String#compareTo}.
 */
public final class BuiltinStringPredicateHandlers {

    private BuiltinStringPredicateHandlers() {}

    /** Op names this class provides handlers for. */
    public static Map<String, OpaqueEvalHandler> handlers() {
        Map<String, OpaqueEvalHandler> m = new LinkedHashMap<>();
        m.put("STARTS_WITH", BuiltinStringPredicateHandlers::startsWith);
        m.put("ENDS_WITH", BuiltinStringPredicateHandlers::endsWith);
        m.put("CONTAINS", BuiltinStringPredicateHandlers::contains);
        m.put("LIKE", BuiltinStringPredicateHandlers::like);
        return m;
    }

    // === STARTS_WITH ==============================================================

    private static BitVector startsWith(
            VectorSchemaRoot args, EvalMode mode, boolean inverted, BufferAllocator allocator) {
        int rows = args.getRowCount();
        BitVector out = newVerdicts(rows, allocator);
        // Close the half-built verdict vector if an arg cast/access throws before
        // we hand ownership to the kernel -- the upcall only closes a returned one.
        try {
            VarCharVector arg = (VarCharVector) args.getVector("arg1");
            if (mode == EvalMode.ROW) {
                VarCharVector col = (VarCharVector) args.getVector("arg0");
                for (int i = 0; i < rows; i++) {
                    if (col.isNull(i) || arg.isNull(i)) {
                        out.setNull(i);
                        continue;
                    }
                    boolean hit = startsWithBytes(col.get(i), arg.get(i));
                    out.set(i, (hit ^ inverted) ? 1 : 0);
                }
                out.setValueCount(rows);
                return out;
            }

            // STATS mode. NOT STARTS_WITH can't be reasoned about on min/max -> abstain.
            if (inverted) {
                return allKeep(out, rows);
            }
            StructVector stats = (StructVector) args.getVector("arg0");
            VarCharVector minVec = (VarCharVector) stats.getChildByOrdinal(0);
            VarCharVector maxVec = (VarCharVector) stats.getChildByOrdinal(1);
            for (int i = 0; i < rows; i++) {
                if (arg.isNull(i)) {
                    out.setNull(i);
                    continue;
                }
                byte[] prefix = arg.get(i);
                if (prefix.length == 0) {
                    out.set(i, 1); // every value starts with the empty prefix
                    continue;
                }
                if (minVec.isNull(i) || maxVec.isNull(i)) {
                    out.setNull(i); // no stats -> can't prune
                    continue;
                }
                // Values with prefix P occupy [P, nextPrefix(P)). A file [min, max]
                // can contain one iff max >= P and min < nextPrefix(P).
                byte[] min = minVec.get(i);
                byte[] max = maxVec.get(i);
                boolean keep = compareBytes(max, prefix) >= 0;
                if (keep) {
                    byte[] upper = nextPrefix(prefix);
                    keep = upper == null || compareBytes(min, upper) < 0;
                }
                out.set(i, keep ? 1 : 0);
            }
            out.setValueCount(rows);
            return out;
        } catch (Throwable t) {
            out.close();
            throw t;
        }
    }

    // === ENDS_WITH / CONTAINS / LIKE (row-mode only; stats abstain) ===============

    private static BitVector endsWith(
            VectorSchemaRoot args, EvalMode mode, boolean inverted, BufferAllocator allocator) {
        return rowOnly(args, mode, inverted, allocator,
            (v, a) -> endsWithBytes(v, a));
    }

    private static BitVector contains(
            VectorSchemaRoot args, EvalMode mode, boolean inverted, BufferAllocator allocator) {
        return rowOnly(args, mode, inverted, allocator,
            (v, a) -> indexOfBytes(v, a) >= 0);
    }

    private static BitVector like(
            VectorSchemaRoot args, EvalMode mode, boolean inverted, BufferAllocator allocator) {
        // SQL LIKE with '%'/'_' wildcards and '\' escape. Real eval per row; stats abstain.
        return rowOnly(args, mode, inverted, allocator,
            (v, a) -> sqlLike(decode(v), decode(a)));
    }

    @FunctionalInterface
    private interface BytePredicate {
        boolean test(byte[] value, byte[] arg);
    }

    private static BitVector rowOnly(
            VectorSchemaRoot args, EvalMode mode, boolean inverted, BufferAllocator allocator,
            BytePredicate op) {
        int rows = args.getRowCount();
        BitVector out = newVerdicts(rows, allocator);
        try {
            if (mode != EvalMode.ROW) {
                // Can't prune a suffix/substring/pattern on min/max -> keep every file.
                return allKeep(out, rows);
            }
            VarCharVector col = (VarCharVector) args.getVector("arg0");
            VarCharVector arg = (VarCharVector) args.getVector("arg1");
            for (int i = 0; i < rows; i++) {
                if (col.isNull(i) || arg.isNull(i)) {
                    out.setNull(i);
                    continue;
                }
                boolean hit = op.test(col.get(i), arg.get(i));
                out.set(i, (hit ^ inverted) ? 1 : 0);
            }
            out.setValueCount(rows);
            return out;
        } catch (Throwable t) {
            out.close();
            throw t;
        }
    }

    // === Byte helpers (unsigned lexicographic, UTF-8 order) =======================

    private static boolean startsWithBytes(byte[] value, byte[] prefix) {
        if (prefix.length > value.length) {
            return false;
        }
        for (int i = 0; i < prefix.length; i++) {
            if (value[i] != prefix[i]) {
                return false;
            }
        }
        return true;
    }

    private static boolean endsWithBytes(byte[] value, byte[] suffix) {
        if (suffix.length > value.length) {
            return false;
        }
        int off = value.length - suffix.length;
        for (int i = 0; i < suffix.length; i++) {
            if (value[off + i] != suffix[i]) {
                return false;
            }
        }
        return true;
    }

    private static int indexOfBytes(byte[] value, byte[] needle) {
        if (needle.length == 0) {
            return 0;
        }
        outer:
        for (int i = 0; i + needle.length <= value.length; i++) {
            for (int j = 0; j < needle.length; j++) {
                if (value[i + j] != needle[j]) {
                    continue outer;
                }
            }
            return i;
        }
        return -1;
    }

    private static int compareBytes(byte[] a, byte[] b) {
        int n = Math.min(a.length, b.length);
        for (int i = 0; i < n; i++) {
            int ai = a[i] & 0xFF;
            int bi = b[i] & 0xFF;
            if (ai != bi) {
                return ai - bi;
            }
        }
        return a.length - b.length;
    }

    /**
     * Smallest byte string strictly greater than every string with prefix
     * {@code p} -- i.e. {@code p} with its last non-{@code 0xFF} byte
     * incremented and the trailing {@code 0xFF}s dropped. Returns {@code null}
     * when {@code p} is all {@code 0xFF} (no finite upper bound).
     */
    private static byte[] nextPrefix(byte[] p) {
        for (int i = p.length - 1; i >= 0; i--) {
            if ((p[i] & 0xFF) != 0xFF) {
                byte[] out = Arrays.copyOf(p, i + 1);
                out[i] = (byte) ((p[i] & 0xFF) + 1);
                return out;
            }
        }
        return null;
    }

    private static String decode(byte[] b) {
        return new String(b, StandardCharsets.UTF_8);
    }

    // === SQL LIKE ('%' = any run, '_' = any one char, '\' = escape) ===============
    //
    // Tokenize (resolving escapes), then two-pointer greedy match -- O(value *
    // pattern), no backtracking blowup. Matching is per UTF-16 code unit, so
    // supplementary-plane chars split under '_'.
    //
    // Escape handling is permissive (`\X` -> literal X; trailing `\` -> literal `\`),
    // whereas the kernel's LikeExpressionEvaluator only allows `\_`, `\%`, `\\`. The
    // two must be reconciled before LIKE is pushed down end-to-end.

    private static final int TOKEN_ANY = -1;
    private static final int TOKEN_ONE = -2;

    private static boolean sqlLike(String value, String pattern) {
        int[] toks = tokenize(pattern);
        int vi = 0;
        int ti = 0;
        int star = -1;
        int mark = 0;
        int vn = value.length();
        int tn = toks.length;
        while (vi < vn) {
            if (ti < tn && (toks[ti] == TOKEN_ONE || (toks[ti] >= 0 && value.charAt(vi) == toks[ti]))) {
                vi++;
                ti++;
            } else if (ti < tn && toks[ti] == TOKEN_ANY) {
                star = ti;
                mark = vi;
                ti++;
            } else if (star != -1) {
                ti = star + 1;
                mark++;
                vi = mark;
            } else {
                return false;
            }
        }
        while (ti < tn && toks[ti] == TOKEN_ANY) {
            ti++;
        }
        return ti == tn;
    }

    /** Pattern -> token array: ANY, ONE, or a literal char (escapes resolved). */
    private static int[] tokenize(String pattern) {
        int[] toks = new int[pattern.length()];
        int n = 0;
        for (int i = 0; i < pattern.length(); i++) {
            char c = pattern.charAt(i);
            if (c == '%') {
                toks[n++] = TOKEN_ANY;
            } else if (c == '_') {
                toks[n++] = TOKEN_ONE;
            } else if (c == '\\' && i + 1 < pattern.length()) {
                toks[n++] = pattern.charAt(++i);
            } else {
                toks[n++] = c;
            }
        }
        return Arrays.copyOf(toks, n);
    }

    // === verdict-vector helpers ===================================================

    private static BitVector newVerdicts(int rows, BufferAllocator allocator) {
        BitVector out = new BitVector("verdicts", allocator);
        out.allocateNew(rows);
        return out;
    }

    private static BitVector allKeep(BitVector out, int rows) {
        for (int i = 0; i < rows; i++) {
            out.setNull(i); // null == keep, per the handler contract
        }
        out.setValueCount(rows);
        return out;
    }
}
