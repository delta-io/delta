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
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.FieldType;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Pure-Arrow unit tests for the built-in string-predicate handlers. No FFI --
 * builds the args batches by hand and inspects the verdict {@link BitVector}.
 */
class BuiltinStringPredicateHandlersTest {

    private BufferAllocator allocator;

    @BeforeEach
    void setUp() {
        allocator = new RootAllocator();
    }

    @AfterEach
    void tearDown() {
        allocator.close();
    }

    private OpaqueEvalHandler handler(String op) {
        Map<String, OpaqueEvalHandler> all = BuiltinStringPredicateHandlers.handlers();
        OpaqueEvalHandler h = all.get(op);
        assertTrue(h != null, "no built-in handler for " + op);
        return h;
    }

    // === STARTS_WITH row mode =====================================================

    @Test
    void startsWithRowMode() {
        try (VectorSchemaRoot args = rowArgs(
                Arrays.asList("apple", "banana", null, "apricot"), "ap")) {
            BitVector v = handler("STARTS_WITH").evaluate(args, EvalMode.ROW, false, allocator);
            assertVerdicts(v, Boolean.TRUE, Boolean.FALSE, null, Boolean.TRUE);
            v.close();
        }
    }

    @Test
    void startsWithRowModeInverted() {
        try (VectorSchemaRoot args = rowArgs(Arrays.asList("apple", "banana"), "ap")) {
            BitVector v = handler("STARTS_WITH").evaluate(args, EvalMode.ROW, true, allocator);
            assertVerdicts(v, Boolean.FALSE, Boolean.TRUE);
            v.close();
        }
    }

    // === STARTS_WITH stats mode (file pruning) ====================================

    @Test
    void startsWithStatsMode_keepSkipNull() {
        // row0 [a,c]: range overlaps prefix "ap" -> keep
        // row1 [x,z]: min "x" >= nextPrefix("ap")="aq" -> skip
        // row2 [g,gz]: max "gz" < "ap"? no; min "g" < "aq"? no -> skip
        // row3 null stats -> keep (null)
        try (VectorSchemaRoot args = statsArgs(
                Arrays.asList("a", "x", "g", null),
                Arrays.asList("c", "z", "gz", null),
                "ap")) {
            BitVector v = handler("STARTS_WITH").evaluate(args, EvalMode.STATS, false, allocator);
            assertVerdicts(v, Boolean.TRUE, Boolean.FALSE, Boolean.FALSE, null);
            v.close();
        }
    }

    @Test
    void startsWithStatsMode_minMaxStraddlesPrefix() {
        // [aa, az] with prefix "ap": max "az" >= "ap" and min "aa" < "aq" -> keep
        // [aq, az] with prefix "ap": min "aq" >= nextPrefix "aq" -> skip
        try (VectorSchemaRoot args = statsArgs(
                Arrays.asList("aa", "aq"),
                Arrays.asList("az", "az"),
                "ap")) {
            BitVector v = handler("STARTS_WITH").evaluate(args, EvalMode.STATS, false, allocator);
            assertVerdicts(v, Boolean.TRUE, Boolean.FALSE);
            v.close();
        }
    }

    @Test
    void startsWithStatsMode_emptyPrefixKeepsAll() {
        try (VectorSchemaRoot args = statsArgs(
                Arrays.asList("m", "x"), Arrays.asList("n", "z"), "")) {
            BitVector v = handler("STARTS_WITH").evaluate(args, EvalMode.STATS, false, allocator);
            assertVerdicts(v, Boolean.TRUE, Boolean.TRUE);
            v.close();
        }
    }

    @Test
    void startsWithStatsMode_invertedAbstains() {
        try (VectorSchemaRoot args = statsArgs(
                Arrays.asList("a", "x"), Arrays.asList("c", "z"), "ap")) {
            BitVector v = handler("STARTS_WITH").evaluate(args, EvalMode.STATS, true, allocator);
            assertVerdicts(v, (Boolean) null, null); // abstain -> keep every file
            v.close();
        }
    }

    // === ENDS_WITH / CONTAINS / LIKE ==============================================

    @Test
    void endsWithRowMode() {
        try (VectorSchemaRoot args = rowArgs(Arrays.asList("apple", "grape", "kiwi"), "e")) {
            BitVector v = handler("ENDS_WITH").evaluate(args, EvalMode.ROW, false, allocator);
            assertVerdicts(v, Boolean.TRUE, Boolean.TRUE, Boolean.FALSE);
            v.close();
        }
    }

    @Test
    void endsWithStatsModeAbstains() {
        try (VectorSchemaRoot args = statsArgs(
                Arrays.asList("a", "x"), Arrays.asList("c", "z"), "e")) {
            BitVector v = handler("ENDS_WITH").evaluate(args, EvalMode.STATS, false, allocator);
            assertVerdicts(v, (Boolean) null, null); // suffix can't prune on min/max
            v.close();
        }
    }

    @Test
    void containsRowMode() {
        try (VectorSchemaRoot args = rowArgs(Arrays.asList("apple", "grape", "kiwi"), "pp")) {
            BitVector v = handler("CONTAINS").evaluate(args, EvalMode.ROW, false, allocator);
            assertVerdicts(v, Boolean.TRUE, Boolean.FALSE, Boolean.FALSE);
            v.close();
        }
    }

    @Test
    void likeRowMode() {
        // pattern a%e : starts 'a', ends 'e', anything between
        try (VectorSchemaRoot args = rowArgs(
                Arrays.asList("apple", "ace", "axe", "bee"), "a%e")) {
            BitVector v = handler("LIKE").evaluate(args, EvalMode.ROW, false, allocator);
            assertVerdicts(v, Boolean.TRUE, Boolean.TRUE, Boolean.TRUE, Boolean.FALSE);
            v.close();
        }
    }

    @Test
    void likeRowMode_underscoreWildcard() {
        // pattern a_e : 'a', any one char, 'e'
        try (VectorSchemaRoot args = rowArgs(
                Arrays.asList("ace", "axe", "apple", "ae"), "a_e")) {
            BitVector v = handler("LIKE").evaluate(args, EvalMode.ROW, false, allocator);
            assertVerdicts(v, Boolean.TRUE, Boolean.TRUE, Boolean.FALSE, Boolean.FALSE);
            v.close();
        }
    }

    @Test
    void likeRowMode_anchoringAndTrailingLeadingPercent() {
        // "abc" (no wildcard) is full-match; "ab%" anchors the prefix; "%c" the suffix.
        try (VectorSchemaRoot exact = rowArgs(Arrays.asList("abc", "abcd", "ab"), "abc")) {
            BitVector v = handler("LIKE").evaluate(exact, EvalMode.ROW, false, allocator);
            assertVerdicts(v, Boolean.TRUE, Boolean.FALSE, Boolean.FALSE);
            v.close();
        }
        try (VectorSchemaRoot prefix = rowArgs(Arrays.asList("ab", "abxyz", "a"), "ab%")) {
            BitVector v = handler("LIKE").evaluate(prefix, EvalMode.ROW, false, allocator);
            assertVerdicts(v, Boolean.TRUE, Boolean.TRUE, Boolean.FALSE);
            v.close();
        }
        try (VectorSchemaRoot suffix = rowArgs(Arrays.asList("abc", "abd"), "%c")) {
            BitVector v = handler("LIKE").evaluate(suffix, EvalMode.ROW, false, allocator);
            assertVerdicts(v, Boolean.TRUE, Boolean.FALSE);
            v.close();
        }
    }

    @Test
    void likeRowMode_escapedWildcardIsLiteral() {
        // a\%b matches the literal "a%b", not "axb".
        try (VectorSchemaRoot args = rowArgs(Arrays.asList("a%b", "axb"), "a\\%b")) {
            BitVector v = handler("LIKE").evaluate(args, EvalMode.ROW, false, allocator);
            assertVerdicts(v, Boolean.TRUE, Boolean.FALSE);
            v.close();
        }
    }

    @Test
    void likeRowMode_percentMatchesEmptyAndAll() {
        try (VectorSchemaRoot args = rowArgs(Arrays.asList("", "anything"), "%")) {
            BitVector v = handler("LIKE").evaluate(args, EvalMode.ROW, false, allocator);
            assertVerdicts(v, Boolean.TRUE, Boolean.TRUE);
            v.close();
        }
    }

    @Test
    void endsWithContainsLikeStatsModeAbstain() {
        // Suffix/substring/pattern can't be bounded by min/max -> abstain (keep all).
        for (String op : new String[] {"ENDS_WITH", "CONTAINS", "LIKE"}) {
            try (VectorSchemaRoot args = statsArgs(
                    Arrays.asList("a", "x"), Arrays.asList("c", "z"), "p")) {
                BitVector v = handler(op).evaluate(args, EvalMode.STATS, false, allocator);
                assertVerdicts(v, (Boolean) null, null);
                v.close();
            }
        }
    }

    @Test
    void rowModeInvertedNegatesHitButKeepsNullsNull() {
        // inverted flips a concrete hit; null inputs stay null regardless of `inverted`.
        for (String op : new String[] {"ENDS_WITH", "CONTAINS", "LIKE"}) {
            // "e" hits "apple", misses "kiwi"; LIKE needs a wildcard to anchor the suffix.
            String arg = op.equals("LIKE") ? "%e" : "e";
            try (VectorSchemaRoot args = rowArgs(Arrays.asList("apple", "kiwi", null), arg)) {
                BitVector v = handler(op).evaluate(args, EvalMode.ROW, true, allocator);
                assertVerdicts(v, Boolean.FALSE, Boolean.TRUE, null);
                v.close();
            }
        }
    }

    @Test
    void containsRowMode_emptyNeedleMatchesAll() {
        try (VectorSchemaRoot args = rowArgs(Arrays.asList("apple", ""), "")) {
            BitVector v = handler("CONTAINS").evaluate(args, EvalMode.ROW, false, allocator);
            assertVerdicts(v, Boolean.TRUE, Boolean.TRUE); // indexOfBytes(.., "") == 0
            v.close();
        }
    }

    @Test
    void likeRowMode_consecutivePercentAndTrailingEscape() {
        // consecutive "%%" behaves like a single "%"
        try (VectorSchemaRoot args = rowArgs(Arrays.asList("abc", "ax"), "a%%c")) {
            BitVector v = handler("LIKE").evaluate(args, EvalMode.ROW, false, allocator);
            assertVerdicts(v, Boolean.TRUE, Boolean.FALSE);
            v.close();
        }
        // a trailing lone backslash tokenizes as a literal backslash
        try (VectorSchemaRoot args = rowArgs(Arrays.asList("ab\\", "ab"), "ab\\")) {
            BitVector v = handler("LIKE").evaluate(args, EvalMode.ROW, false, allocator);
            assertVerdicts(v, Boolean.TRUE, Boolean.FALSE);
            v.close();
        }
    }

    // === STARTS_WITH unsigned-byte ordering + nextPrefix boundary =================

    @Test
    void startsWithStatsMode_unsignedUtf8Ordering() {
        // Prefix e-acute (U+00E9) is UTF-8 {0xC3,0xA9}; byte 0xC3 (unsigned 195) > 'z' (0x7A).
        // row0 [a, z]:        max "z" < prefix -> skip (signed compare would wrongly keep)
        // row1 [a, e-acute]:  max == prefix, min "a" < nextPrefix -> keep
        try (VectorSchemaRoot args = statsArgs(
                Arrays.asList("a", "a"), Arrays.asList("z", "é"), "é")) {
            BitVector v = handler("STARTS_WITH").evaluate(args, EvalMode.STATS, false, allocator);
            assertVerdicts(v, Boolean.FALSE, Boolean.TRUE);
            v.close();
        }
    }

    @Test
    void startsWithStatsMode_allFfPrefixHasNoFiniteUpperBound() {
        // prefix {0xFF}: nextPrefix -> null (no finite upper), so keep iff max >= prefix.
        // row0 max {0xFF,0x00} >= {0xFF} -> keep ; row1 max {0xFE} < {0xFF} -> skip.
        try (VectorSchemaRoot args = statsArgsBytes(
                Arrays.asList(new byte[] {0x00}, new byte[] {0x00}),
                Arrays.asList(new byte[] {(byte) 0xFF, 0x00}, new byte[] {(byte) 0xFE}),
                new byte[] {(byte) 0xFF})) {
            BitVector v = handler("STARTS_WITH").evaluate(args, EvalMode.STATS, false, allocator);
            assertVerdicts(v, Boolean.TRUE, Boolean.FALSE);
            v.close();
        }
    }

    // === helpers ==================================================================

    /** Verdict assertions: Boolean.TRUE/FALSE for set bits, null for unknown. */
    private static void assertVerdicts(BitVector v, Boolean... expected) {
        assertEquals(expected.length, v.getValueCount(), "verdict count");
        for (int i = 0; i < expected.length; i++) {
            if (expected[i] == null) {
                assertNull(v.getObject(i), "row " + i + " expected null verdict");
            } else {
                assertEquals(expected[i] ? 1 : 0, v.get(i), "row " + i + " verdict bit");
            }
        }
    }

    private VectorSchemaRoot rowArgs(List<String> values, String arg) {
        VarCharVector col = new VarCharVector("arg0", allocator);
        col.allocateNew(values.size());
        for (int i = 0; i < values.size(); i++) {
            if (values.get(i) == null) {
                col.setNull(i);
            } else {
                col.setSafe(i, values.get(i).getBytes(StandardCharsets.UTF_8));
            }
        }
        col.setValueCount(values.size());
        VarCharVector argVec = broadcast(arg, values.size());
        VectorSchemaRoot root = new VectorSchemaRoot(Arrays.asList((FieldVector) col, argVec));
        root.setRowCount(values.size());
        return root;
    }

    private VectorSchemaRoot statsArgs(List<String> mins, List<String> maxs, String arg) {
        int rows = mins.size();
        StructVector stats = StructVector.empty("arg0", allocator);
        VarCharVector min = stats.addOrGet(
            "f0", FieldType.nullable(ArrowType.Utf8.INSTANCE), VarCharVector.class);
        VarCharVector max = stats.addOrGet(
            "f1", FieldType.nullable(ArrowType.Utf8.INSTANCE), VarCharVector.class);
        stats.addOrGet(
            "f2", FieldType.nullable(new ArrowType.Int(64, true)), BigIntVector.class);
        stats.addOrGet(
            "f3", FieldType.nullable(new ArrowType.Int(64, true)), BigIntVector.class);
        stats.allocateNew();
        for (int i = 0; i < rows; i++) {
            if (mins.get(i) == null) {
                min.setNull(i);
                max.setNull(i);
            } else {
                min.setSafe(i, mins.get(i).getBytes(StandardCharsets.UTF_8));
                max.setSafe(i, maxs.get(i).getBytes(StandardCharsets.UTF_8));
                stats.setIndexDefined(i);
            }
        }
        stats.setValueCount(rows);
        VarCharVector argVec = broadcast(arg, rows);
        VectorSchemaRoot root = new VectorSchemaRoot(Arrays.asList((FieldVector) stats, argVec));
        root.setRowCount(rows);
        return root;
    }

    private VarCharVector broadcast(String value, int rows) {
        VarCharVector vec = new VarCharVector("arg1", allocator);
        vec.allocateNew(rows);
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        for (int i = 0; i < rows; i++) {
            vec.setSafe(i, bytes);
        }
        vec.setValueCount(rows);
        return vec;
    }

    // Raw-byte variants of statsArgs/broadcast: VarCharVector stores arbitrary bytes
    // verbatim (no UTF-8 validation), so these can carry 0xFF and other non-UTF-8
    // bytes that the String overloads can't represent.
    private VectorSchemaRoot statsArgsBytes(List<byte[]> mins, List<byte[]> maxs, byte[] arg) {
        int rows = mins.size();
        StructVector stats = StructVector.empty("arg0", allocator);
        VarCharVector min = stats.addOrGet(
            "f0", FieldType.nullable(ArrowType.Utf8.INSTANCE), VarCharVector.class);
        VarCharVector max = stats.addOrGet(
            "f1", FieldType.nullable(ArrowType.Utf8.INSTANCE), VarCharVector.class);
        stats.addOrGet(
            "f2", FieldType.nullable(new ArrowType.Int(64, true)), BigIntVector.class);
        stats.addOrGet(
            "f3", FieldType.nullable(new ArrowType.Int(64, true)), BigIntVector.class);
        stats.allocateNew();
        for (int i = 0; i < rows; i++) {
            if (mins.get(i) == null) {
                min.setNull(i);
                max.setNull(i);
            } else {
                min.setSafe(i, mins.get(i));
                max.setSafe(i, maxs.get(i));
                stats.setIndexDefined(i);
            }
        }
        stats.setValueCount(rows);
        VarCharVector argVec = broadcastBytes(arg, rows);
        VectorSchemaRoot root = new VectorSchemaRoot(Arrays.asList((FieldVector) stats, argVec));
        root.setRowCount(rows);
        return root;
    }

    private VarCharVector broadcastBytes(byte[] bytes, int rows) {
        VarCharVector vec = new VarCharVector("arg1", allocator);
        vec.allocateNew(rows);
        for (int i = 0; i < rows; i++) {
            vec.setSafe(i, bytes);
        }
        vec.setValueCount(rows);
        return vec;
    }
}
