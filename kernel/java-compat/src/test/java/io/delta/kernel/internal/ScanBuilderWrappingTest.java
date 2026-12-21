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
import io.delta.kernel.ScanBuilder;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;
import io.delta.unified_kernel.StatsOptions;

/**
 * Verifies the {@link ScanBuilderWrapping} contract: with* setters survive both backend
 * idioms (FFI mutates+returns this; JVM returns a fresh builder), build() wraps in a
 * dropin {@link ScanImpl}, and close() forwards to the inner builder.
 */
@BackendParameterized
public class ScanBuilderWrappingTest {

    @Test
    void constructorRejectsNull() {
        assertThrows(NullPointerException.class, () -> new ScanBuilderWrapping(null));
    }

    @Test
    void withFilterCapturesNewBuilderForJvmContract() {
        StubScan first = new StubScan();
        StubScan second = new StubScan();
        StubBuilder a = new StubBuilder(first);
        StubBuilder b = new StubBuilder(second);
        a.nextOnWith = b;  // JVM contract: withFilter returns a fresh builder
        ScanBuilderWrapping w = new ScanBuilderWrapping(a);

        ScanBuilder ret = w.withFilter(stubPredicate());

        assertSame(w, ret, "wrapper always returns this");
        Scan built = w.build();
        assertEquals(1, b.buildCalls.get(), "post-withFilter builder is what build() consumes");
        assertEquals(0, a.buildCalls.get());
        assertSame(second, ((ScanImpl) built).getDelegate());
    }

    @Test
    void withFilterCapturesSameBuilderForFfiContract() {
        StubScan only = new StubScan();
        StubBuilder a = new StubBuilder(only);
        a.nextOnWith = a;  // FFI contract: mutates+returns this
        ScanBuilderWrapping w = new ScanBuilderWrapping(a);
        w.withFilter(stubPredicate());
        Scan built = w.build();
        assertEquals(1, a.buildCalls.get());
        assertSame(only, ((ScanImpl) built).getDelegate());
    }

    @Test
    void buildAlwaysWrapsInScanImpl() {
        StubBuilder a = new StubBuilder(new StubScan());
        ScanBuilderWrapping w = new ScanBuilderWrapping(a);
        Scan built = w.build();
        assertTrue(built instanceof ScanImpl);
    }

    @Test
    void buildDoesNotDoubleWrapWhenInnerReturnsScanImpl() {
        StubScan backend = new StubScan();
        ScanImpl preWrapped = new ScanImpl(backend);
        StubBuilder a = new StubBuilder(preWrapped);
        ScanBuilderWrapping w = new ScanBuilderWrapping(a);
        Scan built = w.build();
        // ScanImpl(ScanImpl) unwraps to the original backend, not double-wrapping.
        assertSame(backend, ((ScanImpl) built).getDelegate());
    }

    @Test
    void closeForwardsToInnerEvenWithoutBuild() {
        StubBuilder a = new StubBuilder(new StubScan());
        ScanBuilderWrapping w = new ScanBuilderWrapping(a);
        w.close();
        assertEquals(1, a.closeCalls.get());
    }

    @Test
    void closeAfterBuildDoesNotThrow() {
        StubBuilder a = new StubBuilder(new StubScan());
        ScanBuilderWrapping w = new ScanBuilderWrapping(a);
        w.build();
        w.close();
        assertEquals(1, a.closeCalls.get());
    }

    @Test
    void statsOptionsForwardPayloadAndCaptureReplacementBuilder() {
        StubBuilder a = new StubBuilder(new StubScan());
        StubBuilder b = new StubBuilder(new StubScan());
        StatsOptions options = StatsOptions.allStructWithExtraIndexed(List.of(List.of("profit")));
        a.nextOnWith = b;
        ScanBuilderWrapping wrapper = new ScanBuilderWrapping(a);
        assertSame(wrapper, wrapper.withStats(options));
        assertSame(options, a.statsOptions);
        wrapper.build();
        assertEquals(1, b.buildCalls.get());
        assertEquals(0, a.buildCalls.get());
    }

    @Test
    void correlationForwardsPayloadAndCapturesReplacementBuilder() {
        StubBuilder original = new StubBuilder(new StubScan());
        StubBuilder replacement = new StubBuilder(new StubScan());
        original.nextOnWith = replacement;
        ScanBuilderWrapping wrapper = new ScanBuilderWrapping(original);
        assertSame(wrapper, wrapper.withCorrelationId("scan-request"));
        assertEquals("scan-request", original.correlationId);
        wrapper.build();
        assertEquals(1, replacement.buildCalls.get());
        assertEquals(0, original.buildCalls.get());
    }

    @Test
    void defaultJvmStatsOptionsRejectPayloads() {
        ScanBuilder jvm = new ScanBuilder() {
            @Override public ScanBuilder withFilter(Predicate predicate) { return this; }
            @Override public ScanBuilder withReadSchema(StructType schema) { return this; }
            @Override public Scan build() { return new StubScan(); }
            @Override public void close() {}
        };
        assertThrows(UnsupportedOperationException.class, () -> jvm.withStats(
            StatsOptions.allStructWithExtraIndexed(List.of(List.of("profit")))));
    }

    // === Helpers =================================================================

    private static Predicate stubPredicate() {
        // The test only needs an instance reference; construct a minimal standalone Predicate.
        return new Predicate("ALWAYS_TRUE", java.util.Collections.emptyList());
    }

    private static final class StubScan implements Scan {
        @Override public CloseableIterator<FilteredColumnarBatch> getScanFiles(Engine engine) {
            return new CloseableIterator<FilteredColumnarBatch>() {
                @Override public boolean hasNext() { return false; }
                @Override public FilteredColumnarBatch next() { throw new NoSuchElementException(); }
                @Override public void close() {}
            };
        }
        @Override public Row getScanState(Engine engine) { return null; }
        @Override public Optional<Predicate> getRemainingFilter() { return Optional.empty(); }
        @Override public void close() {}
    }

    private static final class StubBuilder implements ScanBuilder {
        StatsOptions statsOptions;
        String correlationId;
        final Scan scanToReturn;
        final AtomicInteger buildCalls = new AtomicInteger();
        final AtomicInteger closeCalls = new AtomicInteger();
        ScanBuilder nextOnWith = this;  // default: FFI-style (mutates+returns this)

        StubBuilder(Scan scanToReturn) { this.scanToReturn = scanToReturn; }

        @Override public ScanBuilder withFilter(Predicate predicate) { return nextOnWith; }
        @Override public ScanBuilder withReadSchema(StructType readSchema) { return nextOnWith; }
        @Override public ScanBuilder withStats(StatsOptions options) {
            statsOptions = options;
            return nextOnWith;
        }
        @Override public ScanBuilder withCorrelationId(String id) {
            correlationId = id;
            return nextOnWith;
        }
        @Override public Scan build() { buildCalls.incrementAndGet(); return scanToReturn; }
        @Override public void close() { closeCalls.incrementAndGet(); }
    }
}
