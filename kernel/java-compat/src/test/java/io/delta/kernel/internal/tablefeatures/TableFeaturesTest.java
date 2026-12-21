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

package io.delta.kernel.internal.tablefeatures;

import static io.delta.kernel.internal.tablefeatures.TableFeatures.TABLE_FEATURES;
import static io.delta.kernel.internal.tablefeatures.TableFeatures.validateKernelCanReadTheTable;
import static io.delta.kernel.internal.tablefeatures.TableFeatures.validateKernelCanWriteToTable;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.exceptions.UnsupportedTableFeatureException;
import io.delta.kernel.internal.actions.Format;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.GeographyType;
import io.delta.kernel.types.GeometryType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import io.delta.kernel.types.VariantType;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import io.delta.kernel.util.BackendParameterized;

/**
 * Tests for the standalone {@link TableFeature} / {@link TableFeatures} API. Ported from the Java
 * kernel's {@code TableFeaturesSuite} (Scala), adapted to JUnit 5 and the standalone abstract
 * {@code TableFeature} surface (no {@code wrap}/{@code unwrap}).
 */
@BackendParameterized
public class TableFeaturesTest {

    private static final List<String> READER_WRITER_FEATURES =
        Arrays.asList(
            "catalogManaged",
            "columnMapping",
            "deletionVectors",
            "timestampNtz",
            "typeWidening",
            "typeWidening-preview",
            "v2Checkpoint",
            "vacuumProtocolCheck",
            "variantType",
            "variantType-preview",
            "variantShredding",
            "variantShredding-preview",
            "geospatial");

    private static final List<String> WRITER_ONLY_FEATURES =
        Arrays.asList(
            "allowColumnDefaults",
            "appendOnly",
            "checkpointProtection",
            "invariants",
            "checkConstraints",
            "generatedColumns",
            "changeDataFeed",
            "identityColumns",
            "rowTracking",
            "domainMetadata",
            "icebergCompatV2",
            "icebergCompatV3",
            "inCommitTimestamp",
            "icebergWriterCompatV1",
            "icebergWriterCompatV3",
            "clustering",
            "materializePartitionColumns",
            "collations",
            "collations-preview");

    private static final List<String> LEGACY_FEATURES =
        Arrays.asList(
            "appendOnly",
            "invariants",
            "checkConstraints",
            "generatedColumns",
            "changeDataFeed",
            "identityColumns",
            "columnMapping");

    // == Constants + registry lookups =========================================

    @Test
    void constantsMatchProtocolVersions() {
        assertEquals("delta.feature.", TableFeatures.SET_TABLE_FEATURE_SUPPORTED_PREFIX);
        assertEquals("supported", TableFeatures.SET_TABLE_FEATURE_SUPPORTED_VALUE);
        assertEquals(3, TableFeatures.TABLE_FEATURES_MIN_READER_VERSION);
        assertEquals(7, TableFeatures.TABLE_FEATURES_MIN_WRITER_VERSION);
    }

    @Test
    void getTableFeatureFindsKnownFeature() {
        TableFeature columnMapping = TableFeatures.getTableFeature("columnMapping");
        assertNotNull(columnMapping);
        assertEquals("columnMapping", columnMapping.featureName());
        assertTrue(columnMapping.isReaderWriterFeature());
    }

    @Test
    void getTableFeatureIsCaseInsensitive() {
        assertEquals(
            TableFeatures.getTableFeature("columnMapping"),
            TableFeatures.getTableFeature("COLUMNMAPPING"));
    }

    @Test
    void getTableFeatureThrowsForUnknown() {
        assertThrows(
            UnsupportedTableFeatureException.class,
            () -> TableFeatures.getTableFeature("definitelyNotAFeature"));
    }

    @Test
    void supportsReaderWriterFeaturesMatchesVersionThresholds() {
        assertFalse(TableFeatures.supportsReaderFeatures(2));
        assertTrue(TableFeatures.supportsReaderFeatures(3));
        assertFalse(TableFeatures.supportsWriterFeatures(6));
        assertTrue(TableFeatures.supportsWriterFeatures(7));
    }

    @Test
    void tableFeatureRegistryContainsAllExpectedFeatures() {
        assertEquals(
            READER_WRITER_FEATURES.size() + WRITER_ONLY_FEATURES.size(), TABLE_FEATURES.size());
    }

    // == Feature properties (ported from "basic properties checks") ===========

    @Test
    void featuresAreClassifiedAsReaderWriterOrWriterOnly() {
        for (String feature : READER_WRITER_FEATURES) {
            assertTrue(
                TableFeatures.getTableFeature(feature).isReaderWriterFeature(),
                feature + " should be reader-writer");
        }
        for (String feature : WRITER_ONLY_FEATURES) {
            assertFalse(
                TableFeatures.getTableFeature(feature).isReaderWriterFeature(),
                feature + " should be writer-only");
        }
    }

    @Test
    void legacyFeaturesAreClassifiedAsLegacy() {
        for (String feature : READER_WRITER_FEATURES) {
            assertLegacyClassification(feature);
        }
        for (String feature : WRITER_ONLY_FEATURES) {
            assertLegacyClassification(feature);
        }
    }

    private void assertLegacyClassification(String feature) {
        TableFeature tableFeature = TableFeatures.getTableFeature(feature);
        if (LEGACY_FEATURES.contains(feature)) {
            assertTrue(tableFeature.isLegacyFeature(), feature + " should be legacy");
        } else {
            assertFalse(tableFeature.isLegacyFeature(), feature + " should not be legacy");
        }
    }

    @Test
    void tableFeatureAccessorsReflectDefinition() {
        TableFeature feature = TableFeatures.getTableFeature("rowTracking");
        assertEquals("rowTracking", feature.featureName());
        assertFalse(feature.isReaderWriterFeature());
        // writer-only features have minReaderVersion 0.
        assertEquals(0, feature.minReaderVersion());
        assertEquals(7, feature.minWriterVersion());
        assertFalse(feature.isLegacyFeature());
        assertTrue(feature.hasKernelReadSupport());
        assertEquals("delta.feature.rowTracking", feature.getTableFeatureSupportKey());
    }

    @Test
    void equalityUsesSingletonInstances() {
        TableFeature a = TableFeatures.getTableFeature("columnMapping");
        TableFeature b = TableFeatures.getTableFeature("columnMapping");
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
    }

    @Test
    void requiredFeaturesReturnsDependencySet() {
        TableFeature icebergCompatV2 = TableFeatures.getTableFeature("icebergCompatV2");
        // icebergCompatV2 requires columnMapping per the Delta protocol.
        Set<TableFeature> required = icebergCompatV2.requiredFeatures();
        assertTrue(required.contains(TableFeatures.getTableFeature("columnMapping")));
    }

    // == metadataRequiresFeatureToBeEnabled ===================================

    @Test
    void metadataRequiresFeatureToBeEnabled() {
        Protocol testProtocol = new Protocol(1, 2);
        // Test format: feature, metadata, expected result.
        assertAutoEnable(
            "appendOnly", testMetadata(props("delta.appendOnly", "true")), testProtocol, true);
        assertAutoEnable(
            "appendOnly", testMetadata(props("delta.appendOnly", "false")), testProtocol, false);
        assertAutoEnable("invariants", metadataWith(Col.INVARIANT), testProtocol, true);
        assertAutoEnable("invariants", testMetadata(), testProtocol, false);
        assertAutoEnable(
            "checkConstraints",
            testMetadata(props("delta.constraints.a", "a = b")),
            testProtocol,
            true);
        assertAutoEnable("checkConstraints", testMetadata(), testProtocol, false);
        assertAutoEnable("generatedColumns", metadataWith(Col.GENERATED), testProtocol, true);
        assertAutoEnable("generatedColumns", testMetadata(), testProtocol, false);
        assertAutoEnable(
            "changeDataFeed",
            testMetadata(props("delta.enableChangeDataFeed", "true")),
            testProtocol,
            true);
        assertAutoEnable(
            "changeDataFeed",
            testMetadata(props("delta.enableChangeDataFeed", "false")),
            testProtocol,
            false);
        assertAutoEnable("identityColumns", metadataWith(Col.IDENTITY), testProtocol, true);
        assertAutoEnable("identityColumns", testMetadata(), testProtocol, false);
        assertAutoEnable(
            "columnMapping",
            testMetadata(props("delta.columnMapping.mode", "id")),
            testProtocol,
            true);
        assertAutoEnable(
            "columnMapping",
            testMetadata(props("delta.columnMapping.mode", "none")),
            testProtocol,
            false);
        assertAutoEnable(
            "typeWidening",
            testMetadata(props("delta.enableTypeWidening", "true")),
            testProtocol,
            true);
        assertAutoEnable(
            "typeWidening",
            testMetadata(props("delta.enableTypeWidening", "false")),
            testProtocol,
            false);
        assertAutoEnable("variantType", metadataWith(Col.VARIANT), testProtocol, true);
        assertAutoEnable("variantType", testMetadata(), testProtocol, false);
        assertAutoEnable(
            "rowTracking",
            testMetadata(props("delta.enableRowTracking", "true")),
            testProtocol,
            true);
        assertAutoEnable(
            "rowTracking",
            testMetadata(props("delta.enableRowTracking", "false")),
            testProtocol,
            false);
        assertAutoEnable(
            "deletionVectors",
            testMetadata(props("delta.enableDeletionVectors", "true")),
            testProtocol,
            true);
        assertAutoEnable(
            "deletionVectors",
            testMetadata(props("delta.enableDeletionVectors", "false")),
            testProtocol,
            false);
        assertAutoEnable("timestampNtz", metadataWith(Col.TIMESTAMP_NTZ), testProtocol, true);
        assertAutoEnable("timestampNtz", testMetadata(), testProtocol, false);
        assertAutoEnable("collations", metadataWith(Col.COLLATED_STRING), testProtocol, true);
        assertAutoEnable("collations", testMetadata(), testProtocol, false);
        assertAutoEnable(
            "v2Checkpoint",
            testMetadata(props("delta.checkpointPolicy", "v2")),
            testProtocol,
            true);
        assertAutoEnable(
            "v2Checkpoint",
            testMetadata(props("delta.checkpointPolicy", "classic")),
            testProtocol,
            false);
        assertAutoEnable(
            "icebergCompatV2",
            testMetadata(props("delta.enableIcebergCompatV2", "true")),
            testProtocol,
            true);
        assertAutoEnable(
            "icebergCompatV3",
            testMetadata(props("delta.enableIcebergCompatV3", "true")),
            testProtocol,
            true);
        assertAutoEnable(
            "inCommitTimestamp",
            testMetadata(props("delta.enableInCommitTimestamps", "true")),
            testProtocol,
            true);
        assertAutoEnable(
            "icebergWriterCompatV1",
            testMetadata(props("delta.enableIcebergWriterCompatV1", "true")),
            testProtocol,
            true);
        assertAutoEnable(
            "icebergWriterCompatV3",
            testMetadata(props("delta.enableIcebergWriterCompatV3", "true")),
            testProtocol,
            true);
        assertAutoEnable(
            "variantShredding-preview",
            testMetadata(props("delta.enableVariantShredding", "true")),
            testProtocol,
            true);
        assertAutoEnable("geospatial", metadataWith(Col.GEOMETRY), testProtocol, true);
        assertAutoEnable("geospatial", metadataWith(Col.GEOGRAPHY), testProtocol, true);
        assertAutoEnable("geospatial", testMetadata(), testProtocol, false);
    }

    @Test
    void featuresThatDoNotAutoEnableByMetadata() {
        for (String feature :
            Arrays.asList(
                "checkpointProtection",
                "domainMetadata",
                "vacuumProtocolCheck",
                "clustering",
                "catalogManaged",
                "allowColumnDefaults",
                "variantShredding",
                "collations-preview")) {
            assertFalse(
                TableFeatures.getTableFeature(feature) instanceof FeatureAutoEnabledByMetadata,
                feature + " should not auto-enable by metadata");
        }
    }

    @Test
    void previewFeatureBlocksAutoEnableOfStableFeature() {
        // For graduated features, the stable feature is not auto-enabled if the preview feature is
        // already supported.
        assertPreviewBlocksStable("variantType", metadataWith(Col.VARIANT));
        assertPreviewBlocksStable(
            "typeWidening", testMetadata(props("delta.enableTypeWidening", "true")));
        assertPreviewBlocksStable("collations", metadataWith(Col.COLLATED_STRING));
    }

    private void assertPreviewBlocksStable(String feature, Metadata enablingMetadata) {
        Protocol protocolWithPreview =
            new Protocol(3, 7).withFeature(TableFeatures.getTableFeature(feature + "-preview"));
        boolean enable =
            ((FeatureAutoEnabledByMetadata) TableFeatures.getTableFeature(feature))
                .metadataRequiresFeatureToBeEnabled(protocolWithPreview, enablingMetadata);
        assertFalse(enable, "shouldn't enable non-preview feature " + feature);
    }

    @Test
    void gaFeatureBlocksAutoEnableOfPreviewFeature() {
        // variantShredding has the inverted relationship: only the preview feature is auto-enabled,
        // so verify the preview is NOT auto-enabled when the GA feature is already in protocol.
        Protocol protocolWithGa =
            new Protocol(3, 7).withFeature(TableFeatures.VARIANT_SHREDDING_RW_FEATURE);
        boolean enable =
            ((FeatureAutoEnabledByMetadata) TableFeatures.VARIANT_SHREDDING_PREVIEW_RW_FEATURE)
                .metadataRequiresFeatureToBeEnabled(
                    protocolWithGa, testMetadata(props("delta.enableVariantShredding", "true")));
        assertFalse(
            enable, "shouldn't enable preview feature when GA feature is already supported");
    }

    // == Kernel read/write support ============================================

    @Test
    void hasKernelReadSupportForReaderWriterFeatures() {
        Set<String> results =
            TABLE_FEATURES.stream()
                .filter(TableFeature::isReaderWriterFeature)
                .filter(TableFeature::hasKernelReadSupport)
                .map(TableFeature::featureName)
                .collect(Collectors.toSet());

        Set<String> expected =
            new java.util.HashSet<>(
                Arrays.asList(
                    "catalogManaged",
                    "columnMapping",
                    "v2Checkpoint",
                    "variantType",
                    "variantType-preview",
                    "variantShredding",
                    "variantShredding-preview",
                    "typeWidening",
                    "typeWidening-preview",
                    "deletionVectors",
                    "timestampNtz",
                    "vacuumProtocolCheck",
                    "geospatial"));
        assertEquals(expected, results);
    }

    @Test
    void hasKernelWriteSupportForFeaturesWithEmptyMetadata() {
        Metadata metadata = testMetadata();
        Set<String> results =
            TABLE_FEATURES.stream()
                .filter(f -> f.hasKernelWriteSupport(metadata))
                .map(TableFeature::featureName)
                .collect(Collectors.toSet());

        // checkConstraints, generatedColumns, identityColumns, invariants and changeDataFeed are
        // writable because the metadata has not enabled these features.
        Set<String> expected =
            new java.util.HashSet<>(
                Arrays.asList(
                    "catalogManaged",
                    "checkpointProtection",
                    "columnMapping",
                    "allowColumnDefaults",
                    "v2Checkpoint",
                    "deletionVectors",
                    "vacuumProtocolCheck",
                    "rowTracking",
                    "domainMetadata",
                    "icebergCompatV2",
                    "icebergCompatV3",
                    "inCommitTimestamp",
                    "appendOnly",
                    "invariants",
                    "checkConstraints",
                    "generatedColumns",
                    "changeDataFeed",
                    "timestampNtz",
                    "identityColumns",
                    "typeWidening-preview",
                    "typeWidening",
                    "icebergWriterCompatV1",
                    "icebergWriterCompatV3",
                    "clustering",
                    "variantType-preview",
                    "variantType",
                    "variantShredding",
                    "variantShredding-preview",
                    "materializePartitionColumns",
                    "collations",
                    "collations-preview",
                    "geospatial"));
        assertEquals(expected, results);
    }

    @Test
    void hasKernelWriteSupportFalseWhenMetadataUsesUnsupportedFeature() {
        assertFalse(
            TableFeatures.getTableFeature("invariants")
                .hasKernelWriteSupport(metadataWith(Col.INVARIANT)));
        assertFalse(
            TableFeatures.getTableFeature("checkConstraints")
                .hasKernelWriteSupport(testMetadata(props("delta.constraints.a", "a = b"))));
        assertFalse(
            TableFeatures.getTableFeature("generatedColumns")
                .hasKernelWriteSupport(metadataWith(Col.GENERATED)));
        assertFalse(
            TableFeatures.getTableFeature("identityColumns")
                .hasKernelWriteSupport(metadataWith(Col.IDENTITY)));
    }

    // == validateKernelCanReadTheTable ========================================

    @Test
    void validateKernelCanReadLegacyProtocols() {
        int[][] protocols = {{1, 1}, {1, 2}, {1, 3}, {1, 4}, {2, 5}, {2, 6}};
        for (int[] p : protocols) {
            validateKernelCanReadTheTable(new Protocol(p[0], p[1]), "/test/table");
        }
    }

    @Test
    void validateKernelCanReadSupportedReaderFeatures() {
        for (String feature :
            Arrays.asList(
                "catalogManaged",
                "variantType",
                "variantType-preview",
                "variantShredding",
                "variantShredding-preview",
                "deletionVectors",
                "typeWidening",
                "typeWidening-preview",
                "timestampNtz",
                "v2Checkpoint",
                "vacuumProtocolCheck",
                "allowColumnDefaults",
                "columnMapping",
                "geospatial")) {
            Protocol protocol =
                new Protocol(3, 1, Collections.singleton(feature), Collections.emptySet());
            validateKernelCanReadTheTable(protocol, "/test/table");
        }
    }

    @Test
    void validateKernelCanReadWithUnknownWriterOnlyFeature() {
        // Read is supported when all readerWriter features are supported, even if the table has a
        // writeOnly feature unknown to Kernel.
        Protocol legacyReader =
            new Protocol(1, 7, Collections.emptySet(), Collections.singleton("unknownFeature"));
        validateKernelCanReadTheTable(legacyReader, "/test/table");
    }

    @Test
    void validateKernelCanReadThrowsForUnknownReaderWriterFeature() {
        Protocol protocol =
            new Protocol(
                3,
                7,
                Collections.singleton("unknownFeature"),
                Collections.singleton("unknownFeature"));
        assertThrows(
            UnsupportedTableFeatureException.class,
            () -> validateKernelCanReadTheTable(protocol, "/test/table"));
    }

    @Test
    void validateKernelCanReadThrowsForReaderVersionAboveThree() {
        Protocol protocol =
            new Protocol(4, 7, Collections.emptySet(), Collections.singleton("unknownFeature"));
        assertThrows(
            KernelException.class, () -> validateKernelCanReadTheTable(protocol, "/test/table"));
    }

    // == validateKernelCanWriteToTable ========================================

    @Test
    void validateKernelCanWriteSupportedProtocols() {
        validateKernelCanWriteToTable(new Protocol(1, 1), testMetadata(), "/test/table");
        validateKernelCanWriteToTable(new Protocol(1, 2), testMetadata(), "/test/table");
        validateKernelCanWriteToTable(
            new Protocol(1, 2),
            testMetadata(props("delta.appendOnly", "true")),
            "/test/table");
        validateKernelCanWriteToTable(new Protocol(1, 3), testMetadata(), "/test/table");
        validateKernelCanWriteToTable(new Protocol(1, 4), testMetadata(), "/test/table");
        validateKernelCanWriteToTable(
            new Protocol(3, 7, Collections.singleton("catalogManaged"),
                Collections.singleton("catalogManaged")),
            testMetadata(),
            "/test/table");
    }

    @Test
    void validateKernelCanWriteThrowsForWriterVersionAboveSeven() {
        assertThrows(
            KernelException.class,
            () -> validateKernelCanWriteToTable(new Protocol(3, 8), testMetadata(), "/test/table"));
        assertThrows(
            KernelException.class,
            () -> validateKernelCanWriteToTable(new Protocol(4, 8), testMetadata(), "/test/table"));
    }

    @Test
    void validateKernelCanWriteThrowsForUnsupportedMetadataFeatures() {
        assertThrows(
            UnsupportedTableFeatureException.class,
            () ->
                validateKernelCanWriteToTable(
                    new Protocol(1, 2), metadataWith(Col.INVARIANT), "/test/table"));
        assertThrows(
            UnsupportedTableFeatureException.class,
            () ->
                validateKernelCanWriteToTable(
                    new Protocol(1, 4), metadataWith(Col.GENERATED), "/test/table"));
        assertThrows(
            UnsupportedTableFeatureException.class,
            () ->
                validateKernelCanWriteToTable(
                    new Protocol(2, 6), metadataWith(Col.IDENTITY), "/test/table"));
    }

    @Test
    void validateKernelCanWriteThrowsForUnknownFeatures() {
        // An unknown feature name routes through getTableFeature -> unsupportedTableFeature, which
        // throws UnsupportedTableFeatureException. In the standalone tree this exception extends
        // the shaded KernelException (a deferred exception-parity item), not the standalone
        // KernelException, so assert the concrete type the reference also intercepts.
        assertThrows(
            UnsupportedTableFeatureException.class,
            () ->
                validateKernelCanWriteToTable(
                    new Protocol(
                        1, 7, Collections.emptySet(),
                        Collections.singleton("unknownWriterOnlyFeature")),
                    testMetadata(),
                    "/test/table"));
    }

    // == extractFeaturePropertyOverrides ======================================

    @Test
    void extractFeaturePropertyOverridesReturnsFeaturesAndCleansMetadata() {
        Map<String, String> props = new HashMap<>();
        props.put("delta.feature.deletionVectors", "supported");
        props.put("delta.feature.appendOnly", "supported");
        props.put("anotherkey", "some_value");
        props.put("delta.enableRowTracking", "true");
        Metadata metadata = testMetadata(props);

        io.delta.kernel.internal.util.Tuple2<Set<TableFeature>, Optional<Metadata>> result =
            TableFeatures.extractFeaturePropertyOverrides(metadata);

        assertTrue(result._2.isPresent());
        Set<TableFeature> features = result._1;
        Set<TableFeature> expected =
            new java.util.HashSet<>(
                Arrays.asList(
                    TableFeatures.APPEND_ONLY_W_FEATURE,
                    TableFeatures.DELETION_VECTORS_RW_FEATURE));
        assertEquals(expected, features);

        Map<String, String> expectedConfig = new HashMap<>();
        expectedConfig.put("anotherkey", "some_value");
        expectedConfig.put("delta.enableRowTracking", "true");
        assertEquals(expectedConfig, result._2.get().getConfiguration());
    }

    @Test
    void extractFeaturePropertyOverridesReturnsEmptyWhenNoOverrides() {
        Map<String, String> props = new HashMap<>();
        props.put("anotherkey", "some_value");
        props.put("delta.enableRowTracking", "true");

        io.delta.kernel.internal.util.Tuple2<Set<TableFeature>, Optional<Metadata>> result =
            TableFeatures.extractFeaturePropertyOverrides(testMetadata(props));

        assertTrue(result._1.isEmpty());
        assertFalse(result._2.isPresent());
    }

    @Test
    void extractFeaturePropertyOverridesThrowsForInvalidOverrides() {
        // Invalid value for a known feature -> InvalidConfigurationValueException (a standalone
        // KernelException subclass). Unknown feature name -> getTableFeature throws
        // UnsupportedTableFeatureException (extends the shaded KernelException in the standalone
        // tree, a deferred exception-parity item), so assert that concrete type.
        assertThrows(
            KernelException.class,
            () ->
                TableFeatures.extractFeaturePropertyOverrides(
                    testMetadata(props("delta.feature.deletionVectors", "not_valid_value"))));
        assertThrows(
            UnsupportedTableFeatureException.class,
            () ->
                TableFeatures.extractFeaturePropertyOverrides(
                    testMetadata(props("delta.feature.invalidFeatureName", "supported"))));
    }

    // == isRowTrackingSupported ===============================================

    @Test
    void isRowTrackingSupportedReflectsProtocol() {
        assertFalse(TableFeatures.isRowTrackingSupported(new Protocol(1, 2)));
        Protocol withRowTracking =
            new Protocol(
                1, 7, Collections.emptySet(), Collections.singleton("rowTracking"));
        assertTrue(TableFeatures.isRowTrackingSupported(withRowTracking));
    }

    // == Test utilities =======================================================

    /** Optional schema columns used to exercise metadata-based feature detection. */
    private enum Col {
        INVARIANT,
        TIMESTAMP_NTZ,
        VARIANT,
        GENERATED,
        IDENTITY,
        GEOMETRY,
        GEOGRAPHY,
        COLLATED_STRING
    }

    private static Map<String, String> props(String key, String value) {
        Map<String, String> m = new HashMap<>();
        m.put(key, value);
        return m;
    }

    private static Metadata testMetadata() {
        return testMetadata(Collections.emptyMap());
    }

    private static Metadata metadataWith(Col col) {
        return buildMetadata(Collections.emptyMap(), Collections.singleton(col));
    }

    private static Metadata testMetadata(Map<String, String> tblProps) {
        return buildMetadata(tblProps, Collections.emptySet());
    }

    private static Metadata buildMetadata(Map<String, String> tblProps, Set<Col> cols) {
        StructType schema = createTestSchema(cols);
        return new Metadata(
            "id",
            Optional.of("name"),
            Optional.of("description"),
            new Format("parquet", Collections.emptyMap()),
            schema.toJson(),
            schema,
            Collections.singletonList("c3"),
            Optional.empty(),
            tblProps);
    }

    private static StructType createTestSchema(Set<Col> cols) {
        StructType schema =
            new StructType().add("c1", IntegerType.INTEGER).add("c2", StringType.STRING);
        if (cols.contains(Col.INVARIANT)) {
            schema =
                schema.add(
                    "c3",
                    TimestampType.TIMESTAMP,
                    FieldMetadata.builder()
                        .putString(
                            "delta.invariants",
                            "{\"expression\": { \"expression\": \"x > 3\"} }")
                        .build());
        }
        if (cols.contains(Col.TIMESTAMP_NTZ)) {
            schema = schema.add("c4", TimestampNTZType.TIMESTAMP_NTZ);
        }
        if (cols.contains(Col.VARIANT)) {
            schema = schema.add("c5", VariantType.VARIANT);
        }
        if (cols.contains(Col.GENERATED)) {
            schema =
                schema.add(
                    "c6",
                    IntegerType.INTEGER,
                    FieldMetadata.builder()
                        .putString(
                            "delta.generationExpression", "{\"expression\": \"c1 + 1\"}")
                        .build());
        }
        if (cols.contains(Col.IDENTITY)) {
            schema =
                schema.add(
                    "c7",
                    IntegerType.INTEGER,
                    FieldMetadata.builder()
                        .putLong("delta.identity.start", 1L)
                        .putLong("delta.identity.step", 2L)
                        .putBoolean("delta.identity.allowExplicitInsert", true)
                        .build());
        }
        if (cols.contains(Col.GEOMETRY)) {
            schema = schema.add("c8", GeometryType.ofDefault());
        }
        if (cols.contains(Col.GEOGRAPHY)) {
            schema = schema.add("c9", GeographyType.ofDefault());
        }
        if (cols.contains(Col.COLLATED_STRING)) {
            schema = schema.add("c10", new StringType("ICU.UNICODE.75"));
        }
        return schema;
    }

    private void assertAutoEnable(
        String feature, Metadata metadata, Protocol protocol, boolean expected) {
        TableFeature tableFeature = TableFeatures.getTableFeature(feature);
        assertTrue(
            tableFeature instanceof FeatureAutoEnabledByMetadata,
            feature + " should be auto-enabled by metadata");
        assertEquals(
            expected,
            ((FeatureAutoEnabledByMetadata) tableFeature)
                .metadataRequiresFeatureToBeEnabled(protocol, metadata),
            feature + " with " + metadata.getConfiguration());
    }
}
