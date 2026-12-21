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

import io.delta.unified_kernel.internal.ffi.KernelColumnPath;

import io.delta.kernel.Snapshot;
import io.delta.kernel.clustering.ClusteringColumnInfo;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Optional;

import io.delta.kernel.internal.ffi.jnr.spi.JnrDefaultEngineSpi;
import io.delta.kernel.internal.ffi.jnr.spi.JnrTableManagerSpi;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.TestResourceUtil;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** End-to-end test for the JNR backend's {@code visit_clustering_columns} path. */
@JnrOnly
class JnrClusteringColumnsTest {

    /** Clustered on {@code id} (top-level int) and {@code addr.city} (nested string). */
    private static final String CLUSTERED_PATH =
        TestResourceUtil.getResourcePath(
            JnrClusteringColumnsTest.class, "/basic_clustered/delta");

    /** Clustered table whose current domain entry has no clustering columns. */
    private static final String EMPTY_CLUSTERED_PATH =
        TestResourceUtil.getResourcePath(
            JnrClusteringColumnsTest.class, "/basic_clustered_empty/delta");

    /** No {@code clustering} feature and no {@code delta.clustering} domain. */
    private static final String UNCLUSTERED_PATH =
        TestResourceUtil.getResourcePath(
            JnrClusteringColumnsTest.class, "/basic_append/delta");

    /**
     * Column-mapping ({@code mode=name}) clustered table: the {@code delta.clustering} domain
     * stores {@code col-<uuid>} physical names, which differ from the logical schema names.
     */
    private static final String CLUSTERED_CM_PATH =
        TestResourceUtil.getResourcePath(
            JnrClusteringColumnsTest.class, "/basic_clustered_column_mapping/delta");

    @Test
    void fromKernelPreservesResolvedPathsAndDataType() {
        var column = new io.delta.unified_kernel.Snapshot.ClusteringColumn(
            List.of("physical_parent", "physical_child"), List.of("parent", "child"),
            new io.delta.unified_kernel.schema.DataType.Decimal(12, 2));
        ClusteringColumnInfo converted = SchemaConversions.fromKernel(column);

        assertEquals(new Column(new String[] {"physical_parent", "physical_child"}),
            converted.getPhysicalColumn());
        assertEquals(new Column(new String[] {"parent", "child"}), converted.getLogicalColumn());
        assertEquals(new DecimalType(12, 2), converted.getDataType());
        assertThrows(UnsupportedOperationException.class, converted::unwrap);
    }

    @Test
    void getClusteringColumnInfos_returnsColumnsInDomainOrder() {
        try (Engine engine = newJnrEngine(CLUSTERED_PATH);
             Snapshot snapshot = loadSnapshot(engine, CLUSTERED_PATH)) {
            List<ClusteringColumnInfo> infos =
                snapshot.getClusteringColumnInfos().orElseThrow();

            assertEquals(2, infos.size());
            assertEquals(new Column("id"), infos.get(0).getLogicalColumn());
            assertEquals(IntegerType.INTEGER, infos.get(0).getDataType());
            assertEquals(
                new Column(new String[] {"addr", "city"}), infos.get(1).getLogicalColumn());
            assertEquals(StringType.STRING, infos.get(1).getDataType());
        }
    }

    @Test
    void getClusteringColumnInfos_withoutColumnMappingPhysicalEqualsLogical() {
        // The fixture has no column mapping, so the domain stores the logical names verbatim.
        try (Engine engine = newJnrEngine(CLUSTERED_PATH);
             Snapshot snapshot = loadSnapshot(engine, CLUSTERED_PATH)) {
            for (ClusteringColumnInfo info : snapshot.getClusteringColumnInfos().orElseThrow()) {
                assertEquals(info.getLogicalColumn(), info.getPhysicalColumn());
            }
        }
    }

    @Test
    void getClusteringColumnInfos_withColumnMappingPhysicalDiffersFromLogical() {
        // The domain stores col-<uuid> physical names; the kernel resolves them against the
        // schema so the logical column carries the schema names. This is the only end-to-end
        // exercise of KernelColumnPath against a hyphenated physical name (which the kernel
        // backtick-quotes on the wire) -- the parser must unescape it into a single field.
        try (Engine engine = newJnrEngine(CLUSTERED_CM_PATH);
             Snapshot snapshot = loadSnapshot(engine, CLUSTERED_CM_PATH)) {
            List<ClusteringColumnInfo> infos =
                snapshot.getClusteringColumnInfos().orElseThrow();

            assertEquals(2, infos.size());

            // Logical names follow the schema; physical names are the stored col-<uuid> ids.
            assertEquals(new Column("id"), infos.get(0).getLogicalColumn());
            assertEquals(
                new Column(new String[] {"addr", "city"}), infos.get(1).getLogicalColumn());

            for (ClusteringColumnInfo info : infos) {
                assertFalse(info.getLogicalColumn().equals(info.getPhysicalColumn()),
                    "column mapping must yield distinct physical and logical references");
                for (String part : info.getPhysicalColumn().getNames()) {
                    assertTrue(part.startsWith("col-"),
                        "physical parts should be col-<uuid> ids, got: " + part);
                }
            }
        }
    }

    @Test
    void getClusteringColumnInfos_nestedColumnIsMultiPart() {
        try (Engine engine = newJnrEngine(CLUSTERED_PATH);
             Snapshot snapshot = loadSnapshot(engine, CLUSTERED_PATH)) {
            Column nested = snapshot.getClusteringColumnInfos().orElseThrow()
                .get(1).getLogicalColumn();
            assertEquals(2, nested.getNames().length);
            assertEquals("addr", nested.getNames()[0]);
            assertEquals("city", nested.getNames()[1]);
        }
    }

    @Test
    void getClusteringColumnInfos_unclusteredTableReturnsEmptyOptional() {
        try (Engine engine = newJnrEngine(UNCLUSTERED_PATH);
             Snapshot snapshot = loadSnapshot(engine, UNCLUSTERED_PATH)) {
            assertTrue(snapshot.getClusteringColumnInfos().isEmpty());
        }
    }

    @Test
    void getClusteringColumnInfos_clusteredTableWithNoColumnsReturnsPresentEmptyList() {
        try (Engine engine = newJnrEngine(EMPTY_CLUSTERED_PATH);
             Snapshot snapshot = loadSnapshot(engine, EMPTY_CLUSTERED_PATH)) {
            Optional<List<ClusteringColumnInfo>> infos = snapshot.getClusteringColumnInfos();
            assertTrue(infos.isPresent());
            assertTrue(infos.orElseThrow().isEmpty());
        }
    }

    @Test
    void getClusteringColumnInfos_convertsValuesOnEachCall() {
        try (Engine engine = newJnrEngine(CLUSTERED_PATH);
             Snapshot snapshot = loadSnapshot(engine, CLUSTERED_PATH)) {
            Optional<List<ClusteringColumnInfo>> first = snapshot.getClusteringColumnInfos();
            Optional<List<ClusteringColumnInfo>> second = snapshot.getClusteringColumnInfos();
            assertEquals(first, second);
            assertNotSame(first.orElseThrow(), second.orElseThrow());
        }
    }

    @Test
    void getClusteringColumnInfos_returnedListIsUnmodifiable() {
        try (Engine engine = newJnrEngine(CLUSTERED_PATH);
             Snapshot snapshot = loadSnapshot(engine, CLUSTERED_PATH)) {
            List<ClusteringColumnInfo> infos =
                snapshot.getClusteringColumnInfos().orElseThrow();
            assertThrows(UnsupportedOperationException.class, () -> infos.remove(0));
        }
    }

    @Test
    void getClusteringColumnInfos_infosCarryValueSemantics() {
        try (Engine engine = newJnrEngine(CLUSTERED_PATH);
             Snapshot snapshot = loadSnapshot(engine, CLUSTERED_PATH)) {
            List<ClusteringColumnInfo> infos =
                snapshot.getClusteringColumnInfos().orElseThrow();
            ClusteringColumnInfo rebuilt = ClusteringColumnInfo.of(
                infos.get(0).getPhysicalColumn(),
                infos.get(0).getLogicalColumn(),
                infos.get(0).getDataType());

            assertEquals(infos.get(0), rebuilt);
            assertEquals(infos.get(0).hashCode(), rebuilt.hashCode());
            assertFalse(infos.get(0).equals(infos.get(1)));
        }
    }

    @Test
    void getClusteringColumnInfos_equalsAcrossBackends() {
        // The descriptor is value-typed, so an FFI-built instance must compare equal to the
        // shaded-kernel-built one for the same column. Identity- or delegate-based equality
        // would split the backends.
        //
        // Holds for any type the kernel's tag describes fully. A collated string is the known
        // exception: the tag carries no collation, so the backends report different StringTypes
        // and the descriptors compare unequal. `id` is an int, so it is unaffected.
        try (Engine engine = newJnrEngine(CLUSTERED_PATH);
             Snapshot snapshot = loadSnapshot(engine, CLUSTERED_PATH)) {
            ClusteringColumnInfo fromFfi =
                snapshot.getClusteringColumnInfos().orElseThrow().get(0);
            ClusteringColumnInfo fromJvm = ClusteringColumnInfo.wrap(
                kerneljvm.io.delta.kernel.clustering.ClusteringColumnInfo.resolve(
                    snapshot.getSchema().toJavaKernelType(),
                    new kerneljvm.io.delta.kernel.expressions.Column("id")));

            assertEquals(fromJvm, fromFfi);
            assertEquals(fromFfi, fromJvm);
            assertEquals(fromJvm.hashCode(), fromFfi.hashCode());
            assertEquals(fromJvm.toString(), fromFfi.toString());
        }
    }

    @Test
    void getClusteringColumnInfos_ffiBuiltInfoHasNoShadedDelegate() {
        try (Engine engine = newJnrEngine(CLUSTERED_PATH);
             Snapshot snapshot = loadSnapshot(engine, CLUSTERED_PATH)) {
            ClusteringColumnInfo info =
                snapshot.getClusteringColumnInfos().orElseThrow().get(0);
            assertThrows(UnsupportedOperationException.class, info::unwrap);
        }
    }

    @Test
    void getClusteringColumnInfos_afterCloseThrows() {
        Engine engine = newJnrEngine(CLUSTERED_PATH);
        Snapshot snapshot = loadSnapshot(engine, CLUSTERED_PATH);
        snapshot.close();
        try {
            assertThrows(IllegalStateException.class, snapshot::getClusteringColumnInfos);
        } finally {
            engine.close();
        }
    }

    @Test
    void getClusteringColumnInfos_afterEngineCloseThrows() {
        // The snapshot borrows the engine's kernel handle, so an engine closed out from under it
        // must be rejected rather than handed to the kernel as a freed pointer.
        Engine engine = newJnrEngine(CLUSTERED_PATH);
        try (Snapshot snapshot = loadSnapshot(engine, CLUSTERED_PATH)) {
            engine.close();
            assertThrows(IllegalStateException.class, snapshot::getClusteringColumnInfos);
        }
    }

    private static Engine newJnrEngine(String path) {
        return new JnrDefaultEngineSpi().createForPath(path);
    }

    private static Snapshot loadSnapshot(Engine engine, String path) {
        return new JnrTableManagerSpi().loadSnapshot(engine, path);
    }
}
