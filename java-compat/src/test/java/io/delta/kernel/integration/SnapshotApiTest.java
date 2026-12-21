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

package io.delta.kernel.integration;

import io.delta.kernel.TableManager;

import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.Snapshot;
import io.delta.kernel.SnapshotBuilder;
import io.delta.kernel.exceptions.TableNotFoundException;
import io.delta.kernel.internal.actions.DomainMetadata;
import io.delta.unified_kernel.exceptions.RustKernelException;
import io.delta.kernel.util.BackendParameterized;
import io.delta.kernel.util.FfiOrJnrOnly;
import io.delta.kernel.util.TestResourceUtil;

import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Integration tests for {@link SnapshotImpl} covering the Protocol, Metadata,
 * and table property accessor methods.
 *
 * <p>Uses the {@code all_primitive_types} test fixture which has:
 * <ul>
 *   <li>protocol: minReaderVersion=1, minWriterVersion=2 (legacy, no feature lists)</li>
 *   <li>metadata id: {@code 785499d1-1691-421d-92ac-dfdad48d985f}</li>
 *   <li>no column mapping configured -- mode = NONE</li>
 *   <li>no table features -- feature lists are empty</li>
 * </ul>
 */
@BackendParameterized
public class SnapshotApiTest {

    private static final String TABLE_PATH =
        TestResourceUtil.getResourcePath(SnapshotApiTest.class, "/all_primitive_types/delta");

    private static Snapshot snapshot;

    @BeforeAll
    static void setUp() {
        var engine = DefaultEngine.create(TABLE_PATH);
        snapshot = TableManager.loadSnapshot(engine, TABLE_PATH);
    }

    @AfterAll
    static void tearDown() throws Exception {
        if (snapshot != null) snapshot.close();
    }

    // === Helpers ================================================================

    private static Engine makeEngine(Class<?> c, String resource) {
        return DefaultEngine.create(TestResourceUtil.getResourcePath(c, resource));
    }

    private static Snapshot makeSnapshot(Engine engine, Class<?> c, String resource) {
        return TableManager.loadSnapshot(engine, TestResourceUtil.getResourcePath(c, resource));
    }

    // === Basic snapshot tests ===================================================

    @Test
    void testValidPath() {
        Engine engine = makeEngine(getClass(), "/basic_append/delta");
        assertDoesNotThrow(() -> makeSnapshot(engine, getClass(), "/basic_append/delta"));
    }

    @Test
    void testSchemaJsonIsValid() {
        // Round-tripping the schema as JSON pins the kernel-side serializer on
        // each backend; a marshalling bug that drops a field or mis-encodes a
        // type would diverge here.
        try (Engine engine = makeEngine(getClass(), "/basic_append/delta");
             Snapshot snap = makeSnapshot(engine, getClass(), "/basic_append/delta")) {
            String json = snap.getSchema().toJson();
            assertNotNull(json);
            assertTrue(json.contains("\"type\""),
                "schema JSON must contain a 'type' field; got: " + json);
        }
    }

    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {
        "/basic_append/delta",
        "/basic_partitioned/delta",
        "/basic_ict/delta",
        "/basic_domain_metadata/delta",
        "/nested_types/delta",
        "/all_primitive_types/delta",
        "/table_with_dv_small",
    })
    void loadSnapshotAcrossFixtureMatrix(String resourcePath) {
        // Each backend must successfully load every well-known fixture.
        // Catches per-fixture regressions a single-fixture suite would miss
        // (schema-visitor edge cases, in-commit timestamps, domain metadata,
        // DV-bearing logs).
        try (Engine engine = makeEngine(getClass(), resourcePath);
             Snapshot snap = makeSnapshot(engine, getClass(), resourcePath)) {
            assertNotNull(snap, "loadSnapshot returned null for " + resourcePath);
            assertTrue(snap.getVersion() >= 0,
                "version must be non-negative for " + resourcePath + "; got: "
                    + snap.getVersion());
            assertNotNull(snap.getSchema(), "schema null for " + resourcePath);
            String json = snap.getSchema().toJson();
            assertNotNull(json, "schema JSON null for " + resourcePath);
            assertTrue(json.contains("\"type\""),
                "schema JSON malformed for " + resourcePath + "; got: " + json);
        }
    }

    @Test
    void testInCommitTimestamp() throws Exception {
        String tablePath = TestResourceUtil.getResourcePath(getClass(), "/basic_ict/delta");
        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot snap = TableManager.loadSnapshot(engine, tablePath)) {

            // This is the inCommitTimestamp value baked into the fixture's version 0 commit.
            assertEquals(1712091400000L, snap.getTimestamp(engine),
                "ICT-enabled fixture should report the inCommitTimestamp, not commitInfo.timestamp");
            assertEquals(
                Optional.of("true"), snap.getTableProperty("delta.enableInCommitTimestamps"));
        }
    }

    @Test
    void testRowTrackingHighWaterMarkPresent() throws Exception {
        String tablePath = TestResourceUtil.getResourcePath(getClass(), "/crc_full/delta");
        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot snap = TableManager.loadSnapshot(engine, tablePath)) {
            assertEquals(OptionalLong.of(9L), snap.getRowTrackingHighWaterMark(engine));
        }
    }

    @Test
    void testRowTrackingHighWaterMarkAbsent() throws Exception {
        String tablePath = TestResourceUtil.getResourcePath(getClass(), "/basic_append/delta");
        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot snap = TableManager.loadSnapshot(engine, tablePath)) {
            assertEquals(OptionalLong.empty(), snap.getRowTrackingHighWaterMark(engine));
        }
    }

    @Test
    @FfiOrJnrOnly
    void testRowTrackingHighWaterMarkChecksCapturedEngine() throws Exception {
        String tablePath = TestResourceUtil.getResourcePath(getClass(), "/crc_full/delta");
        Engine capturedEngine = DefaultEngine.create(tablePath);
        Snapshot snap = TableManager.loadSnapshot(capturedEngine, tablePath);
        try (Engine callerEngine = DefaultEngine.create(tablePath)) {
            capturedEngine.close();
            IllegalStateException ex = assertThrows(IllegalStateException.class,
                () -> snap.getRowTrackingHighWaterMark(callerEngine));
            assertTrue(ex.getMessage().toLowerCase(java.util.Locale.ROOT).contains("engine"));
            assertTrue(ex.getMessage().contains("closed"));
        } finally {
            snap.close();
        }
    }

    @Test
    @FfiOrJnrOnly
    void testInvalidPath() {
        // A non-existent path is a table-not-found condition: it surfaces at the table-load
        // boundary as a typed TableNotFoundException carrying the low-level RustKernelException
        // (with the raw kernel message) as its cause.
        Engine engine = makeEngine(getClass(), "/basic_append/delta");
        TableNotFoundException ex = assertThrows(TableNotFoundException.class, () ->
            TableManager.loadSnapshot(engine, "/this/path/does/not/exist")
        );
        RustKernelException cause = assertInstanceOf(RustKernelException.class, ex.getCause());
        assertEquals(
            "Invalid table location: Path does not exist: \"/this/path/does/not/exist/\".",
            cause.getMessage()
        );
    }

    @Test
    void testSnapshotAtVersion() throws Exception {
        String tablePath = TestResourceUtil.getResourcePath(getClass(), "/basic_partitioned/delta");
        Engine engine = DefaultEngine.create(tablePath);

        try (SnapshotBuilder builder = TableManager.builder(engine, tablePath);
             Snapshot v0 = builder.atVersion(0).build()) {
            assertEquals(0, v0.getVersion());
        }

        try (SnapshotBuilder builder = TableManager.builder(engine, tablePath);
             Snapshot v1 = builder.atVersion(1).build()) {
            assertEquals(1, v1.getVersion());
        }
    }

    @Test
    void testVersion() {
        String tablePath = TestResourceUtil.getResourcePath(getClass(), "/basic_append/delta");
        Engine engine = DefaultEngine.create(tablePath);
        Snapshot snap = TableManager.loadSnapshot(engine, tablePath);
        assertEquals(1, snap.getVersion());
    }

    // === CRC-derived file stats =================================================

    @Test
    void fileStatsFromCrc() {
        // The crc_full fixture carries a CRC at version 0 with numFiles=10 and
        // tableSizeBytes=5259. Both backends read those two scalars off it: the JVM
        // backend via the kerneljvm CRCInfo, the native backend via snapshot_file_stats.
        try (Engine engine = makeEngine(getClass(), "/crc_full/delta");
             Snapshot snap = makeSnapshot(engine, getClass(), "/crc_full/delta")) {
            assertEquals(OptionalLong.of(10L), snap.getNumOfFilesOpt());
            assertEquals(OptionalLong.of(5259L), snap.getTableSizeBytesOpt());
        }
    }

    @Test
    void fileStatsAbsentWithoutCrc() {
        // No .crc next to the commit, so there are no file stats to report. Absence is
        // a normal outcome here, not an error.
        try (Engine engine = makeEngine(getClass(), "/basic_append/delta");
             Snapshot snap = makeSnapshot(engine, getClass(), "/basic_append/delta")) {
            assertFalse(snap.getNumOfFilesOpt().isPresent());
            assertFalse(snap.getTableSizeBytesOpt().isPresent());
        }
    }

    @Test
    void fileStatsAreStableAcrossRepeatCalls() {
        // The native backend caches the CRC read behind a loaded-flag; a second call
        // must return the same values rather than an empty "already read" result.
        try (Engine engine = makeEngine(getClass(), "/crc_full/delta");
             Snapshot snap = makeSnapshot(engine, getClass(), "/crc_full/delta")) {
            assertEquals(snap.getNumOfFilesOpt(), snap.getNumOfFilesOpt());
            assertEquals(snap.getTableSizeBytesOpt(), snap.getTableSizeBytesOpt());
            assertEquals(OptionalLong.of(10L), snap.getNumOfFilesOpt());
        }
    }

    @Test
    void testDomainMetadata() {
        String tablePath = TestResourceUtil.getResourcePath(getClass(), "/basic_domain_metadata/delta");
        Engine engine = DefaultEngine.create(tablePath);
        Snapshot snap = TableManager.loadSnapshot(engine, tablePath);

        Optional<String> config = snap.getDomainMetadata(engine, "domain1");
        assertTrue(config.isPresent());
        assertEquals("domain1_commit0", config.get());
    }

    @Test
    void testDomainMetadataAbsentReturnsEmpty() {
        String tablePath = TestResourceUtil.getResourcePath(getClass(), "/basic_domain_metadata/delta");
        Engine engine = DefaultEngine.create(tablePath);
        Snapshot snap = TableManager.loadSnapshot(engine, tablePath);
        Optional<String> result = snap.getDomainMetadata(engine, "nonexistent_domain");
        assertTrue(result.isEmpty(),
            "getDomainMetadata must return Optional.empty() for absent domain, not throw NPE");
    }

    @Test
    void testActiveDomainMetadataMap() {
        String tablePath =
            TestResourceUtil.getResourcePath(getClass(), "/basic_domain_metadata/delta");
        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot snap = TableManager.loadSnapshot(engine, tablePath)) {
            Map<String, DomainMetadata> active = snap.getActiveDomainMetadataMap();

            assertEquals(1, active.size());
            assertTrue(active.containsKey("domain1"));
            assertEquals(
                new DomainMetadata("domain1", "domain1_commit0", false),
                active.get("domain1"));
            assertThrows(UnsupportedOperationException.class,
                () -> active.put("domain2", new DomainMetadata("domain2", "cfg", false)));
        }
    }

    @Test
    @FfiOrJnrOnly
    void testGetDomainMetadata_throwsClearErrorAfterEngineClosed() {
        String tablePath = TestResourceUtil.getResourcePath(getClass(), "/basic_domain_metadata/delta");
        Engine engine = DefaultEngine.create(tablePath);
        Snapshot snap = TableManager.loadSnapshot(engine, tablePath);
        try {
            engine.close();
            IllegalStateException ex = assertThrows(IllegalStateException.class,
                () -> snap.getDomainMetadata(engine, "domain1"),
                "getDomainMetadata on a closed engine must throw IllegalStateException, "
                    + "not surface an opaque native error");
            assertTrue(ex.getMessage().toLowerCase(java.util.Locale.ROOT).contains("engine")
                    && ex.getMessage().contains("closed"),
                "error message should mention the closed-engine contract; got: "
                    + ex.getMessage());
        } finally {
            try { snap.close(); } catch (Exception ignored) {}
        }
    }

    @Test
    void testGetTablePropertiesEmpty() {
        String tablePath = TestResourceUtil.getResourcePath(getClass(), "/basic_append/delta");
        Engine engine = DefaultEngine.create(tablePath);
        Snapshot snap = TableManager.loadSnapshot(engine, tablePath);

        Map<String, String> props = snap.getTableProperties();
        assertNotNull(props);
        assertTrue(props.isEmpty());
    }

    @Test
    void testGetTablePropertiesNonEmpty() throws Exception {
        String tablePath = TestResourceUtil.getResourcePath(getClass(), "/table_with_dv_small");
        Engine engine = DefaultEngine.create(tablePath);
        Snapshot snap = TableManager.loadSnapshot(engine, tablePath);

        Map<String, String> props = snap.getTableProperties();
        assertNotNull(props);
        assertEquals(2, props.size());
        assertEquals("true", props.get("delta.enableDeletionVectors"));
        assertEquals("none", props.get("delta.columnMapping.mode"));
    }

    @Test
    void testGetPartitions() {
        String tablePath = TestResourceUtil.getResourcePath(getClass(), "/basic_partitioned/delta");
        Engine engine = DefaultEngine.create(tablePath);
        Snapshot snap = TableManager.loadSnapshot(engine, tablePath);

        List<String> partitions = snap.getPartitionColumnNames();
        assertEquals(1, partitions.size());
        assertEquals("letter", partitions.get(0));
    }

    // === Protocol struct tests ==================================================

    @Test
    void testGetProtocol_versions() {
        Protocol protocol = snapshot.getProtocol();
        assertEquals(1, protocol.getMinReaderVersion());
        assertEquals(2, protocol.getMinWriterVersion());
    }

    @Test
    void testGetProtocol_noFeatureLists() {
        // Legacy protocol (minReader=1, minWriter=2) has no feature lists
        Protocol protocol = snapshot.getProtocol();
        assertTrue(protocol.getReaderFeatures().isEmpty());
        assertTrue(protocol.getWriterFeatures().isEmpty());
        assertFalse(protocol.supportsReaderFeatures());
        assertFalse(protocol.supportsWriterFeatures());
    }

    @Test
    void testGetProtocol_knownFeatureNotPresent() {
        // Legacy protocol (minReader=1, minWriter=2) has no feature lists
        Protocol protocol = snapshot.getProtocol();
        assertFalse(protocol.getReaderAndWriterFeatures().contains("deletionVectors"));
        assertFalse(protocol.getReaderAndWriterFeatures().contains("rowTracking"));
        assertFalse(protocol.getReaderAndWriterFeatures().contains("columnMapping"));
    }

    @Test
    void testGetProtocol_equalsHashCode() {
        Protocol p1 = snapshot.getProtocol();
        Protocol p2 = snapshot.getProtocol();
        assertEquals(p1, p2);
        assertEquals(p1.hashCode(), p2.hashCode());
    }

    // === Metadata struct tests ==================================================

    @Test
    void testGetMetadata_id() {
        Metadata metadata = snapshot.getMetadata();
        assertEquals("785499d1-1691-421d-92ac-dfdad48d985f", metadata.getId());
    }

    @Test
    void testGetMetadata_formatProvider() {
        Metadata metadata = snapshot.getMetadata();
        assertEquals("parquet", metadata.getFormat().getProvider());
    }

    @Test
    void testGetMetadata_optionalFields() {
        Metadata metadata = snapshot.getMetadata();
        assertTrue(metadata.getName().isEmpty());
        assertTrue(metadata.getDescription().isEmpty());
        // createdTime may or may not be set -- just verify it returns without throwing
        assertNotNull(metadata.getCreatedTime());
    }

    @Test
    void testGetMetadata_schema() {
        Metadata metadata = snapshot.getMetadata();
        assertNotNull(metadata.getSchema());
        // all_primitive_types should have a non-empty schema
        assertFalse(metadata.getSchema().fields().isEmpty());
        assertNotNull(metadata.getSchemaString());
        assertFalse(metadata.getSchemaString().isEmpty());
    }

    @Test
    void testGetMetadata_configuration() {
        Metadata metadata = snapshot.getMetadata();
        assertNotNull(metadata.getConfiguration());
        // all_primitive_types has no table properties, so configuration is empty
        assertTrue(metadata.getConfiguration().isEmpty());
    }

    @Test
    void testGetMetadata_configurationNonEmpty() throws Exception {
        String tablePath = TestResourceUtil.getResourcePath(getClass(), "/table_with_dv_small");
        Engine engine = DefaultEngine.create(tablePath);
        Snapshot snap = TableManager.loadSnapshot(engine, tablePath);

        Metadata metadata = snap.getMetadata();
        Map<String, String> config = metadata.getConfiguration();
        assertNotNull(config);
        assertEquals(2, config.size());
        assertEquals("true", config.get("delta.enableDeletionVectors"));
        assertEquals("none", config.get("delta.columnMapping.mode"));
    }

    @Test
    void testGetMetadata_partitionColumns() {
        Metadata metadata = snapshot.getMetadata();
        assertNotNull(metadata.getPartitionColNames());
        // all_primitive_types is not partitioned
        assertTrue(metadata.getPartitionColNames().isEmpty());
    }

    @Test
    void testGetMetadata_partitionColumnsNonEmpty() {
        String tablePath = TestResourceUtil.getResourcePath(getClass(), "/basic_partitioned/delta");
        Engine engine = DefaultEngine.create(tablePath);
        Snapshot snap = TableManager.loadSnapshot(engine, tablePath);

        Metadata metadata = snap.getMetadata();
        assertTrue(metadata.getPartitionColNames().contains("letter"));
    }

    @Test
    void testGetMetadata_equalsHashCode() {
        Metadata m1 = snapshot.getMetadata();
        Metadata m2 = snapshot.getMetadata();
        assertEquals(m1, m2);
        assertEquals(m1.hashCode(), m2.hashCode());
    }

    @Test
    void testGetMetadata_toString() {
        Metadata metadata = snapshot.getMetadata();
        String s = metadata.toString();
        assertNotNull(s);
        assertTrue(s.contains("785499d1-1691-421d-92ac-dfdad48d985f"));
    }

    // === Snapshot convenience accessor tests ========================================

    @Test
    void testGetMinReaderVersion() {
        assertEquals(1, snapshot.getMinReaderVersion());
    }

    @Test
    void testGetMinWriterVersion() {
        assertEquals(2, snapshot.getMinWriterVersion());
    }

    @Test
    void testIsRowTrackingSupported() {
        // all_primitive_types has legacy protocol (minWriter=2) with no row tracking
        assertFalse(snapshot.isRowTrackingSupported());
    }

    @Test
    void testGetMetadataId() {
        assertEquals("785499d1-1691-421d-92ac-dfdad48d985f", snapshot.getMetadataId());
    }

    @Test
    void testGetTableProperty_present() throws Exception {
        String tablePath = TestResourceUtil.getResourcePath(getClass(), "/table_with_dv_small");
        Engine engine = DefaultEngine.create(tablePath);
        Snapshot snap = TableManager.loadSnapshot(engine, tablePath);
        Optional<String> val = snap.getTableProperty("delta.enableDeletionVectors");
        assertTrue(val.isPresent());
        assertEquals("true", val.get());
    }

    @Test
    void testGetTableProperty_absent() {
        Optional<String> val = snapshot.getTableProperty("nonexistent.key");
        assertTrue(val.isEmpty());
    }

    @Test
    void testGetTableProperties_convenienceMatchesMetadata() throws Exception {
        String tablePath = TestResourceUtil.getResourcePath(getClass(), "/table_with_dv_small");
        Engine engine = DefaultEngine.create(tablePath);
        Snapshot snap = TableManager.loadSnapshot(engine, tablePath);
        Map<String, String> fromConvenience = snap.getTableProperties();
        Map<String, String> fromMetadata = snap.getMetadata().getConfiguration();
        assertEquals(fromMetadata, fromConvenience);
    }

    // === Captured-engine lifecycle tests ========================================
    // Cover the no-arg getScanBuilder() guard against use-after-close on the engine
    // captured at snapshot construction. Without the guard, the second call below
    // would surface an opaque IllegalStateException from the native linker the moment
    // the dead engine handle is passed into a downstream FFI call; with it, callers
    // get a clear "captured engine was closed" error at the call site of the
    // contract violation.

    @Test
    @FfiOrJnrOnly
    void testEngineIsClosed_flipsAfterClose() {
        String tablePath = TestResourceUtil.getResourcePath(getClass(), "/basic_append/delta");
        Engine engine = DefaultEngine.create(tablePath);
        assertFalse(engine.isClosed(), "freshly-created engine should report open");
        engine.close();
        assertTrue(engine.isClosed(), "engine should report closed after close()");
        // close() is idempotent; isClosed() must remain true.
        engine.close();
        assertTrue(engine.isClosed(), "engine should remain closed across repeated close() calls");
    }

    @Test
    void testGetScanBuilderNoArg_succeedsWhileEngineIsOpen() {
        String tablePath = TestResourceUtil.getResourcePath(getClass(), "/basic_append/delta");
        Engine engine = DefaultEngine.create(tablePath);
        Snapshot snap = TableManager.loadSnapshot(engine, tablePath);
        try {
            assertDoesNotThrow(() -> snap.getScanBuilder(),
                "no-arg getScanBuilder() must work while the captured engine is open");
        } finally {
            try { snap.close(); } catch (Exception ignored) {}
            engine.close();
        }
    }

    @Test
    @FfiOrJnrOnly
    void testGetScanBuilderNoArg_throwsClearErrorAfterEngineClosed() {
        String tablePath = TestResourceUtil.getResourcePath(getClass(), "/basic_append/delta");
        Engine engine = DefaultEngine.create(tablePath);
        Snapshot snap = TableManager.loadSnapshot(engine, tablePath);
        try {
            engine.close();
            IllegalStateException ex = assertThrows(IllegalStateException.class,
                snap::getScanBuilder,
                "no-arg getScanBuilder() on a snapshot whose captured engine was closed "
                    + "must throw IllegalStateException, not surface an opaque native error");
            // Message should call out the contract violation explicitly so callers can
            // locate the engine-close call without spelunking the native stack trace.
            assertTrue(ex.getMessage().contains("captured engine was closed"),
                "error message should mention the captured-engine-closed contract; got: "
                    + ex.getMessage());
        } finally {
            try { snap.close(); } catch (Exception ignored) {}
        }
    }
}
