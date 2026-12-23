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

package io.delta.kernel.internal.actions;

import io.delta.kernel.internal.tablefeatures.TableFeature;
import io.delta.kernel.internal.tablefeatures.TableFeatures;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

/**
 * Verbatim port of the reference {@code ProtocolSuite} (Scala) to pin the standalone
 * {@link Protocol} + table-feature logic to the reference behavior.
 *
 * <p>Skipped cases (API genuinely absent in the standalone tree):
 *
 * <ul>
 *   <li>The 9 "Invalid protocol versions" cases: the reference calls {@code Protocol.validate()},
 *       which does not exist on the standalone {@code Protocol}.
 *   <li>"extract protocol from the row representation": the reference calls {@code
 *       Protocol.fromRow(Row)}, which does not exist on the standalone {@code Protocol} (only
 *       {@code fromColumnVector(ColumnVector, int)} is available).
 * </ul>
 */
@BackendParameterized
public class ProtocolParityTest {

    // == Helpers ==============================================================

    private static Set<String> set(String... names) {
        return new HashSet<>(java.util.Arrays.asList(names));
    }

    private static TableFeature feat(String name) {
        return TableFeatures.getTableFeature(name);
    }

    private static Set<String> featureNames(Set<TableFeature> features) {
        Set<String> names = new HashSet<>();
        for (TableFeature f : features) {
            names.add(f.featureName());
        }
        return names;
    }

    private static List<TableFeature> featureList(String... names) {
        List<TableFeature> features = new ArrayList<>();
        for (String name : names) {
            features.add(feat(name));
        }
        return features;
    }

    private static void assertVersionsAndFeatures(
            Protocol p, int rv, int wv, Set<String> rf, Set<String> wf) {
        assertEquals(rv, p.getMinReaderVersion());
        assertEquals(wv, p.getMinWriterVersion());
        assertEquals(rf, p.getReaderFeatures());
        assertEquals(wf, p.getWriterFeatures());
    }

    // == getImplicitlySupportedFeatures =======================================

    // For each case: getImplicitlySupportedFeatures and getImplicitlyAndExplicitlySupported are the
    // expected feature set, getExplicitlySupportedFeatures is empty.
    private static void assertImplicitFeatures(
            int minReaderVersion, int minWriterVersion, Set<String> expected) {
        Protocol protocol = new Protocol(minReaderVersion, minWriterVersion);
        assertEquals(expected, featureNames(protocol.getImplicitlySupportedFeatures()));
        assertEquals(
                expected, featureNames(protocol.getImplicitlyAndExplicitlySupportedFeatures()));
        assertEquals(
                Collections.emptySet(),
                featureNames(protocol.getExplicitlySupportedFeatures()));
    }

    @Test
    void implicitFeaturesR1W1() {
        assertImplicitFeatures(1, 1, set());
    }

    @Test
    void implicitFeaturesR1W2() {
        assertImplicitFeatures(1, 2, set("appendOnly", "invariants"));
    }

    @Test
    void implicitFeaturesR1W3() {
        assertImplicitFeatures(1, 3, set("appendOnly", "invariants", "checkConstraints"));
    }

    @Test
    void implicitFeaturesR1W4() {
        assertImplicitFeatures(
                1,
                4,
                set("appendOnly", "invariants", "checkConstraints", "changeDataFeed",
                        "generatedColumns"));
    }

    @Test
    void implicitFeaturesR2W5() {
        assertImplicitFeatures(
                2,
                5,
                set("appendOnly", "invariants", "checkConstraints", "changeDataFeed",
                        "generatedColumns", "columnMapping"));
    }

    @Test
    void implicitFeaturesR2W6() {
        assertImplicitFeatures(
                2,
                6,
                set("appendOnly", "invariants", "checkConstraints", "changeDataFeed",
                        "generatedColumns", "columnMapping", "identityColumns"));
    }

    // == getExplicitlySupportedFeatures =======================================

    // For each case: protocol (3, 7) with given feature sets; explicit and implicit-and-explicit
    // are the expected set, implicit is empty.
    private static void assertExplicitFeatures(
            Set<String> readerFeatures, Set<String> writerFeatures, Set<String> expected) {
        Protocol protocol = new Protocol(3, 7, readerFeatures, writerFeatures);
        assertEquals(expected, featureNames(protocol.getExplicitlySupportedFeatures()));
        assertEquals(
                expected, featureNames(protocol.getImplicitlyAndExplicitlySupportedFeatures()));
        assertEquals(
                Collections.emptySet(),
                featureNames(protocol.getImplicitlySupportedFeatures()));
    }

    @Test
    void explicitFeaturesEmpty() {
        assertExplicitFeatures(set(), set(), set());
    }

    @Test
    void explicitFeaturesRowTracking() {
        assertExplicitFeatures(set(), set("rowTracking"), set("rowTracking"));
    }

    @Test
    void explicitFeaturesCheckConstraintsRowTracking() {
        assertExplicitFeatures(
                set(),
                set("checkConstraints", "rowTracking"),
                set("checkConstraints", "rowTracking"));
    }

    @Test
    void explicitFeaturesColumnMappingDomainMetadata() {
        assertExplicitFeatures(
                set("columnMapping"),
                set("columnMapping", "domainMetadata"),
                set("columnMapping", "domainMetadata"));
    }

    // == normalized ===========================================================

    private static void assertNormalized(
            int rv, int wv, Set<String> rf, Set<String> wf,
            int expRv, int expWv, Set<String> expRf, Set<String> expWf) {
        Protocol protocol = new Protocol(rv, wv, rf, wf);
        assertVersionsAndFeatures(protocol.normalized(), expRv, expWv, expRf, expWf);
    }

    @Test
    void normalizedR1W1() {
        assertNormalized(1, 1, set(), set(), 1, 1, set(), set());
    }

    @Test
    void normalizedR1W2() {
        assertNormalized(1, 2, set(), set(), 1, 2, set(), set());
    }

    @Test
    void normalizedR2W5() {
        assertNormalized(2, 5, set(), set(), 2, 5, set(), set());
    }

    @Test
    void normalizedFeatureAppendOnlyInvariants() {
        assertNormalized(
                3, 7, set(), set("appendOnly", "invariants"), 1, 2, set(), set());
    }

    @Test
    void normalizedFeatureAppendOnlyInvariantsCheckConstraints() {
        assertNormalized(
                3, 7, set(), set("appendOnly", "invariants", "checkConstraints"),
                1, 3, set(), set());
    }

    @Test
    void normalizedFeatureThroughGeneratedColumns() {
        assertNormalized(
                3,
                7,
                set(),
                set("appendOnly", "invariants", "checkConstraints", "changeDataFeed",
                        "generatedColumns"),
                1, 4, set(), set());
    }

    @Test
    void normalizedFeatureColumnMappingSet() {
        assertNormalized(
                3,
                7,
                set("columnMapping"),
                set("appendOnly", "invariants", "checkConstraints", "changeDataFeed",
                        "generatedColumns", "columnMapping"),
                2, 5, set(), set());
    }

    @Test
    void normalizedReaderDowngradeAppendOnly() {
        assertNormalized(
                1, 7, set(), set("appendOnly"), 1, 7, set(), set("appendOnly"));
    }

    @Test
    void normalizedColumnMappingOnly() {
        assertNormalized(
                3, 7, set("columnMapping"), set("columnMapping"),
                2, 7, set(), set("columnMapping"));
    }

    @Test
    void normalizedColumnMappingDomainMetadata() {
        assertNormalized(
                3, 7, set("columnMapping"), set("columnMapping", "domainMetadata"),
                2, 7, set(), set("columnMapping", "domainMetadata"));
    }

    // == denormalized =========================================================

    private static void assertDenormalized(
            int rv, int wv, Set<String> rf, Set<String> wf,
            int expRv, int expWv, Set<String> expRf, Set<String> expWf) {
        Protocol protocol = new Protocol(rv, wv, rf, wf);
        assertVersionsAndFeatures(protocol.denormalized(), expRv, expWv, expRf, expWf);
    }

    @Test
    void denormalizedR1W1() {
        assertDenormalized(1, 1, set(), set(), 1, 7, set(), set());
    }

    @Test
    void denormalizedR1W2() {
        assertDenormalized(
                1, 2, set(), set(), 1, 7, set(), set("appendOnly", "invariants"));
    }

    @Test
    void denormalizedR2W5() {
        assertDenormalized(
                2, 5, set(), set(),
                2,
                7,
                set(),
                set("appendOnly", "invariants", "checkConstraints", "changeDataFeed",
                        "generatedColumns", "columnMapping"));
    }

    @Test
    void denormalizedInvalidR2W3() {
        assertDenormalized(
                2, 3, set(), set(),
                1, 7, set(), set("appendOnly", "invariants", "checkConstraints"));
    }

    @Test
    void denormalizedFeatureAppendOnlyInvariants() {
        assertDenormalized(
                3, 7, set(), set("appendOnly", "invariants"),
                3, 7, set(), set("appendOnly", "invariants"));
    }

    @Test
    void denormalizedFeatureAppendOnlyInvariantsCheckConstraints() {
        assertDenormalized(
                3, 7, set(), set("appendOnly", "invariants", "checkConstraints"),
                3, 7, set(), set("appendOnly", "invariants", "checkConstraints"));
    }

    // == withFeature and normalized ===========================================

    private static void assertWithFeaturesNormalized(
            List<TableFeature> features,
            int expRv, int expWv, Set<String> expRf, Set<String> expWf) {
        Protocol protocol = new Protocol(3, 7);
        Protocol updated = protocol.withFeatures(features).normalized();
        assertVersionsAndFeatures(updated, expRv, expWv, expRf, expWf);
    }

    @Test
    void withFeatureAppendOnly() {
        assertWithFeaturesNormalized(
                featureList("appendOnly"), 1, 7, set(), set("appendOnly"));
    }

    @Test
    void withFeatureInvariants() {
        assertWithFeaturesNormalized(
                featureList("invariants"), 1, 7, set(), set("invariants"));
    }

    @Test
    void withFeatureAppendOnlyInvariants() {
        assertWithFeaturesNormalized(
                featureList("appendOnly", "invariants"), 1, 2, set(), set());
    }

    @Test
    void withFeatureCheckConstraints() {
        assertWithFeaturesNormalized(
                featureList("checkConstraints"), 1, 7, set(), set("checkConstraints"));
    }

    @Test
    void withFeatureChangeDataFeed() {
        assertWithFeaturesNormalized(
                featureList("changeDataFeed"), 1, 7, set(), set("changeDataFeed"));
    }

    @Test
    void withFeatureAppendOnlyInvariantsCheckConstraints() {
        assertWithFeaturesNormalized(
                featureList("appendOnly", "invariants", "checkConstraints"),
                1, 3, set(), set());
    }

    @Test
    void withFeatureGeneratedColumns() {
        assertWithFeaturesNormalized(
                featureList("generatedColumns"), 1, 7, set(), set("generatedColumns"));
    }

    @Test
    void withFeatureColumnMapping() {
        assertWithFeaturesNormalized(
                featureList("columnMapping"), 2, 7, set(), set("columnMapping"));
    }

    @Test
    void withFeatureIdentityColumns() {
        assertWithFeaturesNormalized(
                featureList("identityColumns"), 1, 7, set(), set("identityColumns"));
    }

    @Test
    void withFeatureIcebergCompatV2() {
        assertWithFeaturesNormalized(
                featureList("icebergCompatV2"),
                2, 7, set(), set("icebergCompatV2", "columnMapping"));
    }

    @Test
    void withFeatureVariantShreddingPreview() {
        assertWithFeaturesNormalized(
                featureList("variantShredding-preview"),
                3,
                7,
                set("variantType", "variantShredding-preview"),
                set("variantType", "variantShredding-preview"));
    }

    @Test
    void withFeatureVariantShredding() {
        assertWithFeaturesNormalized(
                featureList("variantShredding"),
                3,
                7,
                set("variantType", "variantShredding"),
                set("variantType", "variantShredding"));
    }

    @Test
    void withFeatureRowTracking() {
        assertWithFeaturesNormalized(
                featureList("rowTracking"),
                1, 7, set(), set("rowTracking", "domainMetadata"));
    }

    @Test
    void withFeatureCannotAddAtCurrentVersion() {
        Protocol protocol = new Protocol(1, 2);
        UnsupportedOperationException e =
                assertThrows(
                        UnsupportedOperationException.class,
                        () -> protocol.withFeatures(featureList("columnMapping")));
        assertEquals("TableFeature requires higher reader protocol version", e.getMessage());
    }

    // == merge ================================================================

    private static void assertMerge(
            int rv1, int wv1, Set<String> rf1, Set<String> wf1,
            int rv2, int wv2, Set<String> rf2, Set<String> wf2,
            int expRv, int expWv, Set<String> expRf, Set<String> expWf) {
        Protocol protocol1 = new Protocol(rv1, wv1, rf1, wf1);
        Protocol protocol2 = new Protocol(rv2, wv2, rf2, wf2);
        assertVersionsAndFeatures(protocol1.merge(protocol2), expRv, expWv, expRf, expWf);
    }

    @Test
    void mergeR1W1WithR1W2() {
        assertMerge(1, 1, set(), set(), 1, 2, set(), set(), 1, 2, set(), set());
    }

    @Test
    void mergeR1W2WithR1W3() {
        assertMerge(1, 2, set(), set(), 1, 3, set(), set(), 1, 3, set(), set());
    }

    @Test
    void mergeR1W4WithR2W5() {
        assertMerge(1, 4, set(), set(), 2, 5, set(), set(), 2, 5, set(), set());
    }

    @Test
    void mergeR1W4WithR2W6() {
        assertMerge(1, 4, set(), set(), 2, 6, set(), set(), 2, 6, set(), set());
    }

    @Test
    void mergeR1W2WithInvariants() {
        assertMerge(
                1, 2, set(), set(), 1, 7, set(), set("invariants"),
                1, 2, set(), set());
    }

    @Test
    void mergeR1W2WithColumnMapping() {
        assertMerge(
                1, 2, set(), set(), 3, 7, set("columnMapping"), set("columnMapping"),
                2, 7, set(), set("columnMapping", "invariants", "appendOnly"));
    }

    @Test
    void mergeR1W2WithColumnMappingDomainMetadata() {
        assertMerge(
                1, 2, set(), set(),
                3, 7, set("columnMapping"), set("columnMapping", "domainMetadata"),
                2,
                7,
                set(),
                set("domainMetadata", "columnMapping", "invariants", "appendOnly"));
    }

    @Test
    void mergeR2W5WithV2Checkpoint() {
        assertMerge(
                2, 5, set(), set(),
                3, 7, set("v2Checkpoint"), set("v2Checkpoint", "domainMetadata"),
                3,
                7,
                set("columnMapping", "v2Checkpoint"),
                set("domainMetadata", "columnMapping", "v2Checkpoint", "invariants",
                        "appendOnly", "checkConstraints", "changeDataFeed", "generatedColumns"));
    }

    // == serialization round trip =============================================

    @SuppressWarnings("unchecked")
    private static <T> T roundTripSerialize(T obj) throws Exception {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (ObjectOutputStream oos = new ObjectOutputStream(baos)) {
            oos.writeObject(obj);
            oos.flush();
        }
        try (ObjectInputStream ois =
                new ObjectInputStream(new ByteArrayInputStream(baos.toByteArray()))) {
            return (T) ois.readObject();
        }
    }

    @Test
    void protocolSerializationRoundTrip() throws Exception {
        Protocol source =
                new Protocol(
                        3,
                        7,
                        set("columnMapping", "v2Checkpoint"),
                        set("columnMapping", "domainMetadata"));
        Protocol deserialized = roundTripSerialize(source);

        assertEquals(source.getMinReaderVersion(), deserialized.getMinReaderVersion());
        assertEquals(source.getMinWriterVersion(), deserialized.getMinWriterVersion());
        assertEquals(source.getReaderFeatures(), deserialized.getReaderFeatures());
        assertEquals(source.getWriterFeatures(), deserialized.getWriterFeatures());
        assertEquals(
                source.getReaderAndWriterFeatures(), deserialized.getReaderAndWriterFeatures());
        assertEquals(source.supportsReaderFeatures(), deserialized.supportsReaderFeatures());
        assertEquals(source.supportsWriterFeatures(), deserialized.supportsWriterFeatures());
        assertEquals(
                source.getImplicitlySupportedFeatures(),
                deserialized.getImplicitlySupportedFeatures());
        assertEquals(
                source.getExplicitlySupportedFeatures(),
                deserialized.getExplicitlySupportedFeatures());
        assertEquals(
                source.getImplicitlyAndExplicitlySupportedFeatures(),
                deserialized.getImplicitlyAndExplicitlySupportedFeatures());

        assertEquals(source, deserialized);
        assertEquals(source.hashCode(), deserialized.hashCode());
    }

    // == supportsFeature ======================================================

    @Test
    void supportsFeatureLegacyReader1Writer2() {
        // Protocol (1, 2) implicitly supports appendOnly and invariants.
        Protocol protocol = new Protocol(1, 2);
        assertTrue(protocol.supportsFeature(TableFeatures.APPEND_ONLY_W_FEATURE));
        assertTrue(protocol.supportsFeature(TableFeatures.INVARIANTS_W_FEATURE));
        assertFalse(protocol.supportsFeature(TableFeatures.CONSTRAINTS_W_FEATURE));
        assertFalse(protocol.supportsFeature(TableFeatures.COLUMN_MAPPING_RW_FEATURE));
    }

    @Test
    void supportsFeatureLegacyReader2Writer5() {
        // Protocol (2, 5) implicitly supports columnMapping (and other legacy writer features).
        Protocol protocol = new Protocol(2, 5);
        assertTrue(protocol.supportsFeature(TableFeatures.COLUMN_MAPPING_RW_FEATURE));
        assertTrue(protocol.supportsFeature(TableFeatures.CHANGE_DATA_FEED_W_FEATURE));
        assertFalse(protocol.supportsFeature(TableFeatures.IDENTITY_COLUMNS_W_FEATURE));
    }

    @Test
    void supportsFeatureWithTableFeatures() {
        // Protocol (3, 7) with explicit features.
        Protocol protocol =
                new Protocol(
                        3,
                        7,
                        set("columnMapping", "v2Checkpoint"),
                        set("columnMapping", "domainMetadata", "rowTracking"));
        assertTrue(protocol.supportsFeature(TableFeatures.COLUMN_MAPPING_RW_FEATURE));
        assertTrue(protocol.supportsFeature(TableFeatures.CHECKPOINT_V2_RW_FEATURE));
        assertTrue(protocol.supportsFeature(TableFeatures.DOMAIN_METADATA_W_FEATURE));
        assertTrue(protocol.supportsFeature(TableFeatures.ROW_TRACKING_W_FEATURE));

        assertFalse(protocol.supportsFeature(TableFeatures.APPEND_ONLY_W_FEATURE));
        assertFalse(protocol.supportsFeature(TableFeatures.DELETION_VECTORS_RW_FEATURE));
    }

    @Test
    void supportsFeatureOnlyWriterFeatures() {
        // Protocol (1, 7) with only writer features.
        Protocol protocol =
                new Protocol(1, 7, set(), set("appendOnly", "invariants", "domainMetadata"));
        assertTrue(protocol.supportsFeature(TableFeatures.APPEND_ONLY_W_FEATURE));
        assertTrue(protocol.supportsFeature(TableFeatures.INVARIANTS_W_FEATURE));
        assertTrue(protocol.supportsFeature(TableFeatures.DOMAIN_METADATA_W_FEATURE));

        assertFalse(protocol.supportsFeature(TableFeatures.ROW_TRACKING_W_FEATURE));
        assertFalse(protocol.supportsFeature(TableFeatures.COLUMN_MAPPING_RW_FEATURE));
        assertFalse(protocol.supportsFeature(TableFeatures.DELETION_VECTORS_RW_FEATURE));
    }

    @Test
    void supportsFeatureUnknownWriterFeatureCheckingReader() {
        // Protocol with unknown writer features in the set.
        Protocol protocol =
                new Protocol(
                        3, 7, set("columnMapping"), set("columnMapping", "unknownWriterFeature"));
        assertTrue(protocol.supportsFeature(TableFeatures.COLUMN_MAPPING_RW_FEATURE));
        assertFalse(protocol.supportsFeature(TableFeatures.CHECKPOINT_V2_RW_FEATURE));
    }

    @Test
    void supportsFeatureUnknownFeaturesInBothLists() {
        // Protocol with unknown features in both reader and writer feature sets.
        Protocol protocol =
                new Protocol(
                        3,
                        7,
                        set("columnMapping", "unknownReaderWriterFeature"),
                        set("columnMapping", "domainMetadata", "unknownReaderWriterFeature",
                                "unknownWriterFeature"));
        assertTrue(protocol.supportsFeature(TableFeatures.COLUMN_MAPPING_RW_FEATURE));
        assertFalse(protocol.supportsFeature(TableFeatures.CHECKPOINT_V2_RW_FEATURE));

        assertTrue(protocol.supportsFeature(TableFeatures.DOMAIN_METADATA_W_FEATURE));
        assertFalse(protocol.supportsFeature(TableFeatures.ROW_TRACKING_W_FEATURE));
        assertFalse(protocol.supportsFeature(TableFeatures.APPEND_ONLY_W_FEATURE));
    }

    @Test
    void supportsFeatureEmptyFeatureSets() {
        // Protocol (3, 7) with empty feature sets.
        Protocol protocol = new Protocol(3, 7, set(), set());
        assertFalse(protocol.supportsFeature(TableFeatures.APPEND_ONLY_W_FEATURE));
        assertFalse(protocol.supportsFeature(TableFeatures.COLUMN_MAPPING_RW_FEATURE));
        assertFalse(protocol.supportsFeature(TableFeatures.DOMAIN_METADATA_W_FEATURE));
    }
}
