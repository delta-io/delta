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

import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

/** Verifies the public wrapper interfaces do not extend shaded kernel types. */
@BackendParameterized
public class ScanShadeBoundaryTest {

    // === Strategy C: wrapper does not extend shaded ===========================

    @Test
    void scanDoesNotExtendShadedScan() {
        Scan scan = stubScan();
        Object asObject = scan;
        assertFalse(asObject instanceof kerneljvm.io.delta.kernel.Scan);
    }

    @Test
    void scanBuilderDoesNotExtendShadedScanBuilder() {
        ScanBuilder builder = stubScanBuilder();
        Object asObject = builder;
        assertFalse(asObject instanceof kerneljvm.io.delta.kernel.ScanBuilder);
    }

    // === Default behaviors =====================================================

    @Test
    void getRemainingFilterDefaultsToEmpty() {
        Scan scan = stubScan();
        Optional<Predicate> remaining = scan.getRemainingFilter();
        assertSame(Optional.empty(), remaining);
    }

    // === Stub helpers =========================================================

    private static Scan stubScan() {
        return new Scan() {
            @Override
            public CloseableIterator<FilteredColumnarBatch> getScanFiles(Engine engine) {
                throw new UnsupportedOperationException("stub");
            }

            @Override
            public io.delta.kernel.data.Row getScanState(Engine engine) {
                throw new UnsupportedOperationException("stub");
            }

            @Override
            public void close() {}
        };
    }

    private static ScanBuilder stubScanBuilder() {
        return new ScanBuilder() {
            @Override
            public ScanBuilder withFilter(Predicate predicate) {
                return this;
            }

            @Override
            public ScanBuilder withReadSchema(StructType readSchema) {
                return this;
            }

            @Override
            public Scan build() {
                return stubScan();
            }

            @Override
            public void close() {}
        };
    }
}
