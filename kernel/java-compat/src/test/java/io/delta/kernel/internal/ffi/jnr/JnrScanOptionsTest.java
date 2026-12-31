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

package io.delta.kernel.internal.ffi.jnr;

import io.delta.kernel.Snapshot;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.types.StructType;

import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.stream.Stream;
import java.util.function.UnaryOperator;


import io.delta.kernel.internal.ffi.jnr.spi.JnrDefaultEngineSpi;
import io.delta.kernel.internal.ffi.jnr.spi.JnrTableManagerSpi;
import io.delta.kernel.nativeapi.PartitionValuesOptions;
import io.delta.kernel.nativeapi.Scan;
import io.delta.kernel.nativeapi.ScanBuilder;
import io.delta.unified_kernel.StatsOptions;
import io.delta.unified_kernel.StructStats;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.TestResourceUtil;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Effect tests for {@link ScanBuilder#withStats} / {@link ScanBuilder#withPartitionValues}.
 */
@JnrOnly
class JnrScanOptionsTest {

    /**
     * Fixture for the stats cases. Its data schema is a single {@code integer} column.
     */
    private static final String STATS_TABLE =
        TestResourceUtil.getResourcePath(JnrScanOptionsTest.class, "/table_with_dv_small");

    /**
     * Fixture for the partition-value cases.
     */
    private static final String PARTITIONED_TABLE =
        TestResourceUtil.getResourcePath(JnrScanOptionsTest.class, "/basic_partitioned/delta");

    @ParameterizedTest(name = "{0}")
    @MethodSource("statsOptions")
    void statsOptionsControlRawScanMetadata(
            StatsOptions options, boolean expectParsed, boolean expectJson) throws IOException {
        withFirstRawBatch(
            STATS_TABLE,
            builder -> builder.withStats(options),
            (batch, row) -> {
                StructType schema = batch.getSchema();
                // The kernel emits the `stats` column under every option; NONE nulls the
                // values rather than dropping the column.
                assertTrue(schema.indexOf("stats") >= 0,
                    "raw scan schema must always carry 'stats'; got " + schema.fieldNames());
                assertEquals(expectParsed, schema.indexOf("stats_parsed") >= 0,
                    "stats_parsed presence for " + options + "; got " + schema.fieldNames());

                ColumnVector stats = batch.getColumnVector(schema.indexOf("stats"));
                assertEquals(expectJson, !stats.isNullAt(row),
                    "stats JSON presence for " + options);

                if (expectParsed) {
                    int ordinal = schema.indexOf("stats_parsed");
                    ColumnVector parsed = batch.getColumnVector(ordinal);
                    assertFalse(parsed.isNullAt(row),
                        "stats_parsed must be populated for " + options);
                    StructType parsedType = (StructType) schema.at(ordinal).getDataType();
                    int numRecordsOrdinal = parsedType.indexOf("numRecords");
                    assertTrue(numRecordsOrdinal >= 0,
                        "stats_parsed must carry numRecords; got " + parsedType.fieldNames());
                    assertTrue(parsed.getChild(numRecordsOrdinal).getLong(row) > 0,
                        "numRecords must be positive for a fixture file with stats");
                }
            });
    }

    private static Stream<Arguments> statsOptions() {
        return Stream.of(
            Arguments.of(StatsOptions.jsonOnly(),
                /* expectParsed= */ false, /* expectJson= */ true),
            Arguments.of(StatsOptions.allStruct(),
                /* expectParsed= */ true, /* expectJson= */ true),
            Arguments.of(StatsOptions.all(),
                /* expectParsed= */ true, /* expectJson= */ true),
            Arguments.of(StatsOptions.none(),
                /* expectParsed= */ false, /* expectJson= */ false));
    }

    @Test
    void columnSelectionsAndReplacementReachUnifiedKernel() throws IOException {
        String table = TestResourceUtil.getResourcePath(
            JnrScanOptionsTest.class, "/extra-struct-stats");
        List<List<String>> columns = List.of(List.of("cs_net_profit"));
        for (StatsOptions options : List.of(StatsOptions.structColumns(columns),
                StatsOptions.allStructWithExtraIndexed(columns))) {
            withFirstRawBatch(table, builder -> builder.withStats(options), (batch, row) -> {
                StructType parsed = (StructType) batch.getSchema()
                    .at(batch.getSchema().indexOf("stats_parsed")).getDataType();
                StructType min = (StructType) parsed.at(parsed.indexOf("minValues")).getDataType();
                assertEquals(options.structStats() instanceof StructStats.Columns
                    ? 1 : 33, min.length());
                assertTrue(min.indexOf("cs_net_profit") >= 0);
                assertTrue(batch.getColumnVector(batch.getSchema().indexOf("stats")).isNullAt(row));
            });
            withFirstRawBatch(table,
                builder -> builder.withStats(options).withStats(StatsOptions.jsonOnly()),
                (batch, row) -> {
                    assertEquals(-1, batch.getSchema().indexOf("stats_parsed"));
                });
        }
    }

    @ParameterizedTest(name = "{0}")
    @CsvSource({
        // options,          expect partitionValues_parsed
        "STRING_MAP_ONLY,    false",
        "WITH_STRUCT,        true",
    })
    void partitionValuesOptionsControlRawScanMetadata(
            PartitionValuesOptions options, boolean expectParsed) throws IOException {
        withFirstRawBatch(
            PARTITIONED_TABLE,
            builder -> builder.withPartitionValues(options),
            (batch, row) -> {
                StructType schema = batch.getSchema();
                // The raw string map lives under fileConstantValues and is always emitted;
                // the option only adds the typed sibling column.
                assertTrue(schema.indexOf("fileConstantValues") >= 0,
                    "raw scan schema must always carry 'fileConstantValues'; got "
                        + schema.fieldNames());
                assertEquals(expectParsed, schema.indexOf("partitionValues_parsed") >= 0,
                    "partitionValues_parsed presence for " + options + "; got "
                        + schema.fieldNames());

                if (expectParsed) {
                    int ordinal = schema.indexOf("partitionValues_parsed");
                    ColumnVector parsed = batch.getColumnVector(ordinal);
                    assertFalse(parsed.isNullAt(row),
                        "partitionValues_parsed must be populated for " + options);
                    StructType parsedType = (StructType) schema.at(ordinal).getDataType();
                    int letterOrdinal = parsedType.indexOf("letter");
                    assertTrue(letterOrdinal >= 0,
                        "partitionValues_parsed must carry the 'letter' partition column; got "
                            + parsedType.fieldNames());
                    assertNotNull(parsed.getChild(letterOrdinal).getString(row),
                        "partition value for 'letter' must be materialized");
                }
            });
    }

    @Test
    void optionsComposeWithEachOther() throws IOException {
        // The two option families are independent kernel builder fields, so setting one
        // must not reset the other to its default. NONE + WITH_STRUCT is the pair that is
        // observable on a partitioned fixture: if withPartitionValues had reset the stats
        // options, `stats` would come back non-null (the JSON_ONLY default) instead.
        withFirstRawBatch(
            PARTITIONED_TABLE,
            builder -> builder
                .withStats(StatsOptions.none())
                .withPartitionValues(PartitionValuesOptions.WITH_STRUCT),
            (batch, row) -> {
                StructType schema = batch.getSchema();
                assertTrue(schema.indexOf("partitionValues_parsed") >= 0,
                    "partitionValues_parsed must be present; got " + schema.fieldNames());
                ColumnVector stats = batch.getColumnVector(schema.indexOf("stats"));
                assertTrue(stats.isNullAt(row),
                    "StatsOptions.none() must survive a later withPartitionValues call");
            });
    }

    // === Test helpers ===========================================================

    @FunctionalInterface
    private interface BatchAssertions {
        /** @param row index of the first selected row in {@code batch} */
        void check(ColumnarBatch batch, int row);
    }

    /**
     * Open a scan over {@code table} with {@code configure} applied to its builder, drive
     * the kernel's scan-metadata iterator directly, and hand the first batch plus its
     * first selected row index to {@code assertions}.
     *
     * <p>The assertions run inside the iterator's try-with-resources: the batch is backed
     * by Arrow buffers the iterator owns, so it is not valid after close.
     */
    private static void withFirstRawBatch(
            String table,
            UnaryOperator<ScanBuilder> configure,
            BatchAssertions assertions) throws IOException {
        try (Engine engine = new JnrDefaultEngineSpi().createForPath(table);
             Snapshot snapshot = new JnrTableManagerSpi().loadSnapshot(engine, table)) {
            ScanBuilder builder = (ScanBuilder) snapshot.getScanBuilder();
            Scan scan = configure.apply(builder).build();
            try (JnrScan jnrScan = (JnrScan) scan) {
                try (JnrScanFileBatchIter iter = new JnrScanFileBatchIter(
                        jnrScan.unifiedScan().scanMetadata())) {
                    assertTrue(iter.hasNext(), "expected at least one raw scan-metadata batch");
                    FilteredColumnarBatch filtered = iter.next();
                    ColumnarBatch batch = filtered.getData();
                    assertions.check(
                        batch, firstSelectedRow(batch, filtered.getSelectionVector()));
                }
            }
        }
    }

    /**
     * Index of the first row the kernel's selection vector keeps. Log replay can deselect
     * rows even without a predicate (a later commit's remove tombstoning an earlier add),
     * so asserting on row 0 unconditionally could read a dropped file's slot.
     */
    private static int firstSelectedRow(ColumnarBatch batch, Optional<ColumnVector> sv) {
        for (int i = 0; i < batch.getSize(); i++) {
            if (sv.isEmpty() || sv.get().getBoolean(i)) {
                return i;
            }
        }
        throw new AssertionError("raw scan-metadata batch has no selected rows");
    }
}
