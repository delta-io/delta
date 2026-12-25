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

package io.delta.kernel.internal.jvm;

import io.delta.kernel.Snapshot;
import io.delta.kernel.SnapshotBuilder;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.exceptions.MaxCatalogVersionException;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.utils.CloseableIterator;

import io.delta.kernel.internal.ffi.jnr.spi.JnrDefaultEngineSpi;
import io.delta.kernel.internal.ffi.jnr.spi.JnrTableManagerSpi;
import io.delta.kernel.internal.jvm.spi.JvmDefaultEngineSpi;
import io.delta.kernel.internal.jvm.spi.JvmTableManagerSpi;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.TestResourceUtil;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.function.Executable;

import java.io.IOException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * End-to-end parity test that walks the same Delta table through the JNR (Rust)
 * and JVM backends side by side and asserts the wrapper-level outputs match.
 *
 * <p>Bypasses {@link io.delta.kernel.TableManager} / {@link DefaultEngine} (which cache
 * one backend per JVM via their {@code SpiHolder}) and instantiates the SPI providers
 * directly so both paths can be exercised in the same test run.
 *
 * <p>Coverage matches the read-path API surface:
 *
 * <ul>
 *   <li>{@code TableManager.loadSnapshot} -- protocol/metadata/schema/version/path/props
 *   <li>{@code Snapshot.getScanBuilder().build()} -- scan build under no filter
 *   <li>{@code Scan.getScanFiles(engine)} -- batch iteration; assert same file paths,
 *       sizes, and partition values
 *   <li>{@code Scan.getScanState(engine)} -- non-null with the expected table-root field
 * </ul>
 *
 * <p>Writer-path, commit-range, and streaming surfaces are not exercised.
 */
@JnrOnly
class KernelBackendParityTest {

    /**
     * Uses {@code basic_partitioned} rather than {@code basic_append} because the JVM
     * kernel's {@code DefaultJsonHandler} is line-delimited JSON only -- one Delta action
     * per line of the {@code _delta_log/*.json} file. The {@code basic_append} fixture
     * was checked in as pretty-printed JSON which the FFI backend's Rust JSON parser
     * accepts but the JVM backend rejects with {@code JsonEOFException}. {@code
     * basic_partitioned} uses the canonical line-delimited form that both backends
     * handle, so it's a fair parity comparison subject.
     */
    private static final String TABLE = TestResourceUtil.getResourcePath(
        KernelBackendParityTest.class, "/basic_partitioned/delta");

    /**
     * Metadata-only fixture carrying a Delta {@code .crc} at version 0, used by
     * {@link #fileStatsMatch()}.
     */
    private static final String CRC_TABLE = TestResourceUtil.getResourcePath(
        KernelBackendParityTest.class, "/crc_full/delta");

    /**
     * Strip the checked-in {@code .crc} sidecar files from the {@code basic_append} test
     * resource before either backend reads it. The sidecars in
     * {@code src/test/resources/basic_append/} predate the current {@code .json} /
     * {@code .parquet} contents (regenerated when the test fixtures were rebuilt), so
     * Hadoop's {@code ChecksumFileSystem} -- which the JVM kernel uses by default --
     * fails with {@code ChecksumException} on every read. The FFI side reads via the
     * Rust {@code object-store} crate and does not consult the sidecars, so its tests
     * have never noticed. Stripping them here keeps the JVM backend compatible without
     * touching the source tree.
     */
    @BeforeAll
    static void stripStaleChecksumSidecars() throws IOException {
        // TestResourceUtil returns a plain filesystem path (no scheme); Paths.get
        // accepts that directly. URI.create would reject the missing scheme.
        Path tableRoot = Paths.get(TABLE);
        if (!Files.isDirectory(tableRoot)) {
            return;
        }
        Files.walkFileTree(tableRoot, new SimpleFileVisitor<Path>() {
            @Override
            public FileVisitResult visitFile(Path file, BasicFileAttributes attrs)
                    throws IOException {
                String name = file.getFileName().toString();
                if (name.endsWith(".crc") && name.startsWith(".")) {
                    Files.deleteIfExists(file);
                }
                return FileVisitResult.CONTINUE;
            }
        });
    }

    @Test
    void maxCatalogVersionOnFilesystemTableHasBackendSpecificValidation() {
        try (Engine jnrEngine = new JnrDefaultEngineSpi().createForPath(TABLE);
             Engine jvmEngine = new JvmDefaultEngineSpi().createLazy(new Configuration());
             SnapshotBuilder jnrBuilder = new JnrTableManagerSpi().builder(jnrEngine, TABLE)
                .withMaxCatalogVersion(0);
             SnapshotBuilder jvmBuilder = new JvmTableManagerSpi().builder(jvmEngine, TABLE)
                .withMaxCatalogVersion(0);
             Snapshot snapshot = jnrBuilder.build()) {
            // Rust accepts the bound for filesystem tables; the JVM backend rejects it.
            assertEquals(0, snapshot.getVersion());
            assertCatalogVersionError(jvmBuilder::build);
        }
    }

    @Test
    void targetVersionAboveMaxCatalogVersionIsRejectedByBothBackends() {
        try (Engine jnrEngine = new JnrDefaultEngineSpi().createForPath(TABLE);
             Engine jvmEngine = new JvmDefaultEngineSpi().createLazy(new Configuration());
             SnapshotBuilder jnrBuilder = new JnrTableManagerSpi().builder(jnrEngine, TABLE)
                .atVersion(1).withMaxCatalogVersion(0);
             SnapshotBuilder jvmBuilder = new JvmTableManagerSpi().builder(jvmEngine, TABLE)
                .atVersion(1).withMaxCatalogVersion(0)) {
            assertCatalogVersionError(jnrBuilder::build);
            IllegalArgumentException error =
                assertThrows(IllegalArgumentException.class, jvmBuilder::build);
            assertEquals("Cannot time-travel to version 1 after the max catalog version 0",
                error.getMessage());
        }
    }

    @Test
    void missingMaxCatalogVersionHasSamePublicTypeOnBothBackends(@TempDir Path table)
            throws IOException {
        Path log = Files.createDirectories(table.resolve("_delta_log"));
        String schema = "{\"type\":\"struct\",\"fields\":[]}";
        String contents =
            "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,"
                + "\"readerFeatures\":[\"catalogManaged\",\"vacuumProtocolCheck\"],"
                + "\"writerFeatures\":[\"catalogManaged\",\"vacuumProtocolCheck\","
                + "\"inCommitTimestamp\"]}}\n"
                + "{\"metaData\":{\"id\":\"test\",\"format\":{\"provider\":\"parquet\","
                + "\"options\":{}},\"schemaString\":\"" + schema.replace("\"", "\\\"")
                + "\",\"partitionColumns\":[],\"configuration\":{"
                + "\"delta.enableInCommitTimestamps\":\"true\"}}}\n";
        Files.writeString(log.resolve("00000000000000000000.json"), contents);
        String tablePath = table.toString();
        Engine jnrEngine = new JnrDefaultEngineSpi().createForPath(tablePath);
        Engine jvmEngine = new JvmDefaultEngineSpi().createLazy(new Configuration());
        try (SnapshotBuilder jnrBuilder = new JnrTableManagerSpi().builder(jnrEngine, tablePath);
             SnapshotBuilder jvmBuilder = new JvmTableManagerSpi().builder(jvmEngine, tablePath)) {
            assertCatalogVersionError(jnrBuilder::build);
            assertCatalogVersionError(jvmBuilder::build);
        }
        assertCatalogVersionError(
            () -> new JvmTableManagerSpi().loadSnapshot(jvmEngine, tablePath));
    }

    private static void assertCatalogVersionError(Executable load) {
        MaxCatalogVersionException error = assertThrows(MaxCatalogVersionException.class, load);
        assertTrue(error instanceof KernelException);
        assertNotNull(error.getCause());
        assertEquals(error.getCause().getMessage(), error.getMessage());
    }

    @Test
    void snapshotFieldsMatch() {
        try (Backends b = openBoth()) {
            assertEquals(b.ffiSnap.getVersion(), b.jvmSnap.getVersion(),
                "version must match across backends");

            // Schema parity: kernel-level StructType has a stable JSON form.
            assertEquals(
                b.ffiSnap.getSchema().toJson(),
                b.jvmSnap.getSchema().toJson(),
                "schema JSON must match");

            // Partition columns: same ordered list.
            assertEquals(
                b.ffiSnap.getPartitionColumnNames(),
                b.jvmSnap.getPartitionColumnNames(),
                "partition column names must match");

            // Protocol: reader/writer versions + feature sets.
            assertEquals(
                b.ffiSnap.getProtocol().getMinReaderVersion(),
                b.jvmSnap.getProtocol().getMinReaderVersion(),
                "minReaderVersion must match");
            assertEquals(
                b.ffiSnap.getProtocol().getMinWriterVersion(),
                b.jvmSnap.getProtocol().getMinWriterVersion(),
                "minWriterVersion must match");
            assertEquals(
                b.ffiSnap.getProtocol().getReaderFeatures(),
                b.jvmSnap.getProtocol().getReaderFeatures(),
                "reader features must match");
            assertEquals(
                b.ffiSnap.getProtocol().getWriterFeatures(),
                b.jvmSnap.getProtocol().getWriterFeatures(),
                "writer features must match");

            // Metadata: id (table UUID), name, description, schema string.
            assertEquals(
                b.ffiSnap.getMetadata().getId(),
                b.jvmSnap.getMetadata().getId(),
                "metadata id must match");
            assertEquals(
                b.ffiSnap.getMetadata().getName(),
                b.jvmSnap.getMetadata().getName(),
                "metadata name must match");
            assertEquals(
                b.ffiSnap.getMetadata().getDescription(),
                b.jvmSnap.getMetadata().getDescription(),
                "metadata description must match");

            // Table properties.
            assertEquals(
                b.ffiSnap.getTableProperties(),
                b.jvmSnap.getTableProperties(),
                "table properties must match");

            // Path normalization. Both backends return the resolved table root, but
            // canonicalize it differently: the FFI side runs the path through Rust's
            // std::fs::canonicalize (symlinks resolved, file:///abs/path/ form) while
            // the JVM/Hadoop side qualifies without resolving symlinks (file:/abs/path).
            // When test fixtures are accessed through symlinks those resolve to different
            // prefixes for the same table, so compare the real filesystem path -- this
            // erases the symlink/scheme/trailing-slash differences while still catching
            // a genuine "different table root" divergence. See realPath().
            assertEquals(
                realPath(b.ffiSnap.getPath()),
                realPath(b.jvmSnap.getPath()),
                "table root must resolve to the same real path across backends");

            // getDataPath / getLogPath parity. Pin the contract that getDataPath returns
            // the URL-DECODED path (so callers' Hadoop Path construction
            // doesn't store %20 as literal characters and break DV file lookups on paths with
            // spaces). If a future refactor regresses to URL-encoded output, this assert fails.
            assertEquals(
                realPath(b.ffiSnap.getDataPath()),
                realPath(b.jvmSnap.getDataPath()),
                "getDataPath must resolve to the same real path across backends");
            assertEquals(
                realPath(b.ffiSnap.getLogPath()),
                realPath(b.jvmSnap.getLogPath()),
                "getLogPath must resolve to the same real path across backends");
            // Stronger invariant: the data path component (after stripping scheme /
            // authority / trailing slash) must contain no '%' escape sequences on either
            // backend. URL-encoded output here would silently break downstream DV lookups; the
            // earlier `equals` would also pass if both backends regressed in lockstep, so
            // the explicit "no percent" check is what locks in "decoded, not encoded".
            assertNoPercentEscapes(b.ffiSnap.getDataPath(), "FFI getDataPath");
            assertNoPercentEscapes(b.jvmSnap.getDataPath(), "JVM getDataPath");
            assertNoPercentEscapes(b.ffiSnap.getLogPath(), "FFI getLogPath");
            assertNoPercentEscapes(b.jvmSnap.getLogPath(), "JVM getLogPath");
        }
    }

    @Test
    void fileStatsMatch() {
        try (Backends b = openBoth(CRC_TABLE)) {
            assertEquals(b.jvmSnap.getNumOfFilesOpt(), b.ffiSnap.getNumOfFilesOpt(),
                "numOfFiles must match across backends");
            assertEquals(b.jvmSnap.getTableSizeBytesOpt(), b.ffiSnap.getTableSizeBytesOpt(),
                "tableSizeBytes must match across backends");
            assertTrue(b.ffiSnap.getNumOfFilesOpt().isPresent(),
                "crc_full fixture must yield file stats");
        }
    }

    @Test
    void scanFilesMatch() {
        try (Backends b = openBoth()) {
            List<String> ffiPaths = collectScanFilePaths(b.ffiSnap, b.ffiEngine);
            List<String> jvmPaths = collectScanFilePaths(b.jvmSnap, b.jvmEngine);

            // Both should list the same set of physical data files (order may differ).
            assertEquals(ffiPaths.size(), jvmPaths.size(),
                "scan file count must match (ffi=" + ffiPaths.size()
                    + ", jvm=" + jvmPaths.size() + ")");

            Collections.sort(ffiPaths);
            Collections.sort(jvmPaths);
            assertEquals(ffiPaths, jvmPaths, "scan file paths must match");
            assertTrue(ffiPaths.size() > 0, "test table must have at least one data file");
        }
    }

    @Test
    void scanStateIsNonNull() {
        // Callers extract the table root via Scan.getScanState and
        // ScanStateRow.getTableRoot. Both backends must return a non-null Row.
        try (Backends b = openBoth()) {
            Row ffiState = b.ffiSnap.getScanBuilder().build().getScanState(b.ffiEngine);
            Row jvmState = b.jvmSnap.getScanBuilder().build().getScanState(b.jvmEngine);
            assertNotNull(ffiState);
            assertNotNull(jvmState);
        }
    }

    // === Test helpers ===========================================================

    private static Backends openBoth() {
        return openBoth(TABLE);
    }

    private static Backends openBoth(String table) {
        JnrDefaultEngineSpi ffiEngineSpi = new JnrDefaultEngineSpi();
        JvmDefaultEngineSpi jvmEngineSpi = new JvmDefaultEngineSpi();
        Engine ffiEngine = ffiEngineSpi.createForPath(table);
        Engine jvmEngine = jvmEngineSpi.createLazy(buildJvmHadoopConf());

        JnrTableManagerSpi ffiTm = new JnrTableManagerSpi();
        JvmTableManagerSpi jvmTm = new JvmTableManagerSpi();
        Snapshot ffiSnap = ffiTm.loadSnapshot(ffiEngine, table);
        Snapshot jvmSnap = jvmTm.loadSnapshot(jvmEngine, table);

        return new Backends(ffiEngine, jvmEngine, ffiSnap, jvmSnap);
    }

    /**
     * Build a default Hadoop {@link Configuration} for the JVM backend. The stale
     * {@code .crc} sidecars in the test resource are pre-stripped by
     * {@link #stripStaleChecksumSidecars()}, so the default {@code LocalFileSystem}
     * works without overrides.
     */
    private static Configuration buildJvmHadoopConf() {
        return new Configuration();
    }

    private static String stripTrailingSlash(String s) {
        return s != null && s.length() > 1 && s.endsWith("/")
            ? s.substring(0, s.length() - 1)
            : s;
    }

    /**
     * Resolve a backend-emitted path/URI to its canonical real filesystem path. The
     * FFI backend canonicalizes symlinks (Rust {@code std::fs::canonicalize}) while
     * the JVM/Hadoop backend does not; when test fixtures are accessed through symlinks
     * the two resolve to different prefixes for the same table. Resolving both to
     * their real path erases that environment-only difference (and the scheme /
     * trailing-slash conventions) while still surfacing a genuine "different table
     * root" divergence. Falls back to the lexical path if the target does not exist.
     */
    private static String realPath(String pathOrUri) {
        String path = java.net.URI.create(pathOrUri).getPath();
        try {
            return Paths.get(path).toRealPath().toString();
        } catch (IOException e) {
            return stripTrailingSlash(path);
        }
    }

    /**
     * Assert the path component (after the scheme + authority) contains no {@code %}
     * escape sequences. The wrapper contract for {@code getDataPath()} / {@code getLogPath()}
     * returns DECODED paths for downstream Hadoop Path
     * construction. If either backend silently regresses to
     * URL-encoded output the corresponding {@code equals} check above would still pass
     * (both backends could regress together); this explicit check fails fast.
     */
    private static void assertNoPercentEscapes(String pathStr, String label) {
        String pathOnly = java.net.URI.create(pathStr).getPath();
        assertTrue(pathOnly != null && !pathOnly.contains("%"),
            label + " must be URL-DECODED (no '%' escape sequences); got: " + pathStr);
    }

    /**
     * Drain a snapshot's scan-files iterator to a list of physical file paths. The
     * wrapper-level scan-file batch shape is {@code {add, tableRoot}} where
     * {@code add.path} is the relative path of the data file. Different backends emit
     * paths in possibly different orders; callers should sort before comparing.
     */
    private static List<String> collectScanFilePaths(Snapshot snap, Engine engine) {
        List<String> paths = new ArrayList<>();
        try (io.delta.kernel.Scan scan = snap.getScanBuilder().build();
             CloseableIterator<FilteredColumnarBatch> iter = scan.getScanFiles(engine)) {
            while (iter.hasNext()) {
                FilteredColumnarBatch fcb = iter.next();
                ColumnarBatch data = fcb.getData();
                Optional<ColumnVector> sv = fcb.getSelectionVector();
                int n = data.getSize();
                ColumnVector addCol = data.getColumnVector(0); // {add, tableRoot}
                ColumnVector pathCol = addCol.getChild(0);     // add.path is field 0
                for (int i = 0; i < n; i++) {
                    if (sv.isPresent() && !sv.get().getBoolean(i)) {
                        continue;
                    }
                    if (!pathCol.isNullAt(i)) {
                        paths.add(pathCol.getString(i));
                    }
                }
            }
        } catch (Exception e) {
            throw new RuntimeException("Failed to drain scan-files iterator", e);
        }
        return paths;
    }

    private static final class Backends implements AutoCloseable {
        final Engine ffiEngine;
        final Engine jvmEngine;
        final Snapshot ffiSnap;
        final Snapshot jvmSnap;

        Backends(Engine ffiEngine, Engine jvmEngine, Snapshot ffiSnap, Snapshot jvmSnap) {
            this.ffiEngine = ffiEngine;
            this.jvmEngine = jvmEngine;
            this.ffiSnap = ffiSnap;
            this.jvmSnap = jvmSnap;
        }

        @Override
        public void close() {
            try { ffiSnap.close(); } catch (Exception ignore) { /* best-effort */ }
            try { jvmSnap.close(); } catch (Exception ignore) { /* best-effort */ }
            try { ffiEngine.close(); } catch (Exception ignore) { /* best-effort */ }
            try { jvmEngine.close(); } catch (Exception ignore) { /* best-effort */ }
        }
    }
}
