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

package io.delta.kernel;

import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.internal.jvm.data.ColumnarBatchAdapter;
import io.delta.kernel.data.FilteredColumnarBatch;

import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

/**
 * Regression coverage for {@link Scan#transformPhysicalData}.
 *
 * <p>{@code transformPhysicalData} wraps each kerneljvm-produced
 * {@link kerneljvm.io.delta.kernel.data.FilteredColumnarBatch} back into a wrapper
 * {@link FilteredColumnarBatch}. A prior version of the closure passed
 * {@code java.util.Optional.empty()} for the selection vector regardless of what
 * the kerneljvm side returned, which silently included deletion-vector-deleted
 * rows in the output for DV-enabled tables.
 *
 * <p>These tests exercise the package-private {@link Scan#wrapShadedFilteredBatch}
 * helper with hand-constructed kerneljvm types so the assertion is independent of
 * a live Delta scan.
 */
@BackendParameterized
class ScanTransformPhysicalDataTest {

    /**
     * When the shaded batch carries a selection vector, the wrapper must preserve it so
     * consumers see DV-filtered results.
     */
    @Test
    void wrapShadedFilteredBatch_preservesSelectionVector() {
        kerneljvm.io.delta.kernel.data.ColumnarBatch shadedData = newFakeBatch(3);
        kerneljvm.io.delta.kernel.data.ColumnVector shadedSv = newSelectionVector(true, false, true);
        kerneljvm.io.delta.kernel.data.FilteredColumnarBatch shaded =
            new kerneljvm.io.delta.kernel.data.FilteredColumnarBatch(shadedData, Optional.of(shadedSv));

        FilteredColumnarBatch wrapped = Scan.wrapShadedFilteredBatch(shaded);

        Optional<ColumnVector> sv = wrapped.getSelectionVector();
        assertTrue(sv.isPresent(),
            "Selection vector must be preserved across the wrap; this is the B1 regression.");
        ColumnVector w = sv.get();
        assertEquals(3, w.getSize());
        assertTrue(w.getBoolean(0));
        assertFalse(w.getBoolean(1));
        assertTrue(w.getBoolean(2));
    }

    /**
     * When the shaded batch carries no selection vector, the wrapper must also carry
     * no selection vector -- the empty case must not be rewritten to a present-but-empty
     * vector or vice versa.
     */
    @Test
    void wrapShadedFilteredBatch_handlesNoSelectionVector() {
        kerneljvm.io.delta.kernel.data.ColumnarBatch shadedData = newFakeBatch(5);
        kerneljvm.io.delta.kernel.data.FilteredColumnarBatch shaded =
            new kerneljvm.io.delta.kernel.data.FilteredColumnarBatch(shadedData, Optional.empty());

        FilteredColumnarBatch wrapped = Scan.wrapShadedFilteredBatch(shaded);

        assertFalse(wrapped.getSelectionVector().isPresent(),
            "Empty selection vector from shaded kernel must stay empty in the wrapper.");
        assertNotNull(wrapped.getData());
    }

    /**
     * The wrap must not lose the data batch itself either -- a typo that dropped the data
     * would be caught here as a companion to the selection-vector check.
     */
    @Test
    void wrapShadedFilteredBatch_preservesDataBatchSize() {
        kerneljvm.io.delta.kernel.data.ColumnarBatch shadedData = newFakeBatch(7);
        kerneljvm.io.delta.kernel.data.FilteredColumnarBatch shaded =
            new kerneljvm.io.delta.kernel.data.FilteredColumnarBatch(shadedData, Optional.empty());

        FilteredColumnarBatch wrapped = Scan.wrapShadedFilteredBatch(shaded);

        assertNotNull(wrapped.getData(), "Data batch must not be dropped during wrap.");
        assertEquals(7, wrapped.getData().getSize(),
            "Wrapped data batch must reflect the shaded batch's row count.");
    }

    // === Test helpers ============================================================

    /** Minimal kerneljvm {@code ColumnarBatch} with a given row count. */
    private static kerneljvm.io.delta.kernel.data.ColumnarBatch newFakeBatch(int size) {
        kerneljvm.io.delta.kernel.types.StructType schema =
            new kerneljvm.io.delta.kernel.types.StructType();
        return new kerneljvm.io.delta.kernel.data.ColumnarBatch() {
            @Override public kerneljvm.io.delta.kernel.types.StructType getSchema() {
                return schema;
            }
            @Override public kerneljvm.io.delta.kernel.data.ColumnVector getColumnVector(int ordinal) {
                throw new UnsupportedOperationException("test stub");
            }
            @Override public int getSize() {
                return size;
            }
        };
    }

    /** Minimal kerneljvm boolean {@code ColumnVector} from an array. */
    private static kerneljvm.io.delta.kernel.data.ColumnVector newSelectionVector(boolean... bits) {
        return new kerneljvm.io.delta.kernel.data.ColumnVector() {
            @Override public kerneljvm.io.delta.kernel.types.DataType getDataType() {
                return kerneljvm.io.delta.kernel.types.BooleanType.BOOLEAN;
            }
            @Override public int getSize() { return bits.length; }
            @Override public void close() {}
            @Override public boolean isNullAt(int i) { return false; }
            @Override public boolean getBoolean(int i) { return bits[i]; }
        };
    }
}
