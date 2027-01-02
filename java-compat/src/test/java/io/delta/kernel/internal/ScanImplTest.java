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

package io.delta.kernel.internal;

import io.delta.kernel.Scan;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.utils.CloseableIterator;

import org.junit.jupiter.api.Test;

import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

/**
 * Unit tests for the dropin {@link ScanImpl} wrapper; no native lib needed (uses a stub
 * {@link Scan} delegate, and null-arg checks for the kerneljvm reconstruction constructor).
 */
@BackendParameterized
public class ScanImplTest {

    @Test
    void constructorRejectsNullDelegate() {
        assertThrows(NullPointerException.class, () -> new ScanImpl((Scan) null));
    }

    @Test
    void eightArgConstructorRejectsNullArgs() {
        // snapshotSchema is null-checked first, so this trips before the shaded ScanImpl is built.
        assertThrows(NullPointerException.class,
            () -> new ScanImpl(null, null, null, null, null, null, null, null));
    }

    @Test
    void constructorUnwrapsNestedScanImpl() {
        Scan inner = new RecordingScan();
        ScanImpl once = new ScanImpl(inner);
        ScanImpl twice = new ScanImpl(once);
        assertSame(inner, twice.getDelegate(),
            "ScanImpl(ScanImpl) must unwrap to the original backend delegate");
    }

    @Test
    void scanInterfaceMethodsDelegate() {
        RecordingScan inner = new RecordingScan();
        ScanImpl wrapper = new ScanImpl(inner);

        wrapper.getScanFiles(null);
        wrapper.getScanState(null);
        wrapper.getRemainingFilter();
        wrapper.close();

        assertEquals(1, inner.getScanFilesCalls.get());
        assertEquals(1, inner.getScanStateCalls.get());
        assertEquals(1, inner.getRemainingFilterCalls.get());
        assertEquals(1, inner.closeCalls.get());
    }

    @Test
    void getScanFilesTwoArgFallsBackTo1ArgForNonJvmDelegate() {
        RecordingScan inner = new RecordingScan();
        ScanImpl wrapper = new ScanImpl(inner);
        wrapper.getScanFiles(null, true);
        // Stub Scan is not a JvmScan, so the FFI fallback path runs.
        assertEquals(1, inner.getScanFilesCalls.get(),
            "non-JvmScan delegate must route to the 1-arg getScanFiles");
    }

    @Test
    void closeIsIdempotentAcrossAliasedWrappers() {
        RecordingScan inner = new RecordingScan();
        ScanImpl first = new ScanImpl(inner);
        ScanImpl aliased = new ScanImpl(first);
        // Aliasing invariant: both wrappers share the same backend Scan; both close()
        // calls land on the same backend.close(). Backend close() must be idempotent.
        first.close();
        aliased.close();
        assertEquals(2, inner.closeCalls.get());
    }

    // === Helpers =================================================================

    private static final class RecordingScan implements Scan {
        final AtomicInteger getScanFilesCalls = new AtomicInteger();
        final AtomicInteger getScanStateCalls = new AtomicInteger();
        final AtomicInteger getRemainingFilterCalls = new AtomicInteger();
        final AtomicInteger closeCalls = new AtomicInteger();

        @Override
        public CloseableIterator<FilteredColumnarBatch> getScanFiles(Engine engine) {
            getScanFilesCalls.incrementAndGet();
            return emptyIterator();
        }

        @Override
        public Row getScanState(Engine engine) {
            getScanStateCalls.incrementAndGet();
            return null;
        }

        @Override
        public Optional<Predicate> getRemainingFilter() {
            getRemainingFilterCalls.incrementAndGet();
            return Optional.empty();
        }

        @Override
        public void close() {
            closeCalls.incrementAndGet();
        }
    }

    private static CloseableIterator<FilteredColumnarBatch> emptyIterator() {
        return new CloseableIterator<FilteredColumnarBatch>() {
            @Override public boolean hasNext() { return false; }
            @Override public FilteredColumnarBatch next() { throw new NoSuchElementException(); }
            @Override public void close() {}
        };
    }
}
