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

import java.util.Collections;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

/**
 * Tests the {@link Protocol} methods that consume/produce {@link TableFeature} wrappers --
 * introduced alongside the TableFeature wrapper in this layer.
 */
@BackendParameterized
public class ProtocolFeaturesTest {

    @Test
    void supportsFeatureAcceptsWrapperFeature() {
        TableFeature columnMapping = TableFeatures.getTableFeature("columnMapping");
        Protocol with =
                new Protocol(
                        3,
                        7,
                        Collections.singleton("columnMapping"),
                        Collections.singleton("columnMapping"));
        Protocol without = new Protocol(1, 2);
        assertTrue(with.supportsFeature(columnMapping));
        assertFalse(without.supportsFeature(columnMapping));
    }

    @Test
    void withFeatureAddsFeatureWhenProtocolSupportsExplicitFeatures() {
        TableFeature rowTracking = TableFeatures.getTableFeature("rowTracking");
        Protocol base = new Protocol(1, 7);
        Protocol upgraded = base.withFeature(rowTracking);
        assertTrue(upgraded.supportsFeature(rowTracking));
        assertTrue(upgraded.getWriterFeatures().contains("rowTracking"));
    }

    @Test
    void withFeaturesAppliesEachFeatureInTurn() {
        Protocol base = new Protocol(3, 7);
        TableFeature columnMapping = TableFeatures.getTableFeature("columnMapping");
        TableFeature rowTracking = TableFeatures.getTableFeature("rowTracking");
        Protocol upgraded =
                base.withFeatures(java.util.Arrays.asList(columnMapping, rowTracking));
        assertTrue(upgraded.supportsFeature(columnMapping));
        assertTrue(upgraded.supportsFeature(rowTracking));
    }

    @Test
    void getExplicitlySupportedFeaturesReturnsWrapperSet() {
        Protocol p =
                new Protocol(
                        3,
                        7,
                        Collections.singleton("columnMapping"),
                        Collections.singleton("columnMapping"));
        Set<TableFeature> explicit = p.getExplicitlySupportedFeatures();
        assertEquals(1, explicit.size());
        assertTrue(explicit.contains(TableFeatures.getTableFeature("columnMapping")));
    }

    @Test
    void getImplicitlySupportedFeaturesCoversLegacyProtocol() {
        // Legacy (1,3) -> appendOnly, invariants, checkConstraints are implicit.
        Protocol legacy = new Protocol(1, 3);
        Set<TableFeature> implicit = legacy.getImplicitlySupportedFeatures();
        assertTrue(implicit.contains(TableFeatures.getTableFeature("appendOnly")));
    }

    @Test
    void canUpgradeToReflectsFeatureContainment() {
        Protocol smaller = new Protocol(1, 2);
        Protocol larger =
                new Protocol(
                        3,
                        7,
                        Collections.singleton("columnMapping"),
                        Collections.singleton("columnMapping"))
                        .withFeatures(smaller.getImplicitlySupportedFeatures());
        assertTrue(smaller.canUpgradeTo(larger));
    }

    @Test
    void normalizedReturnsWeakestEquivalentProtocol() {
        Protocol featureProtocol =
                new Protocol(1, 7)
                        .withFeature(TableFeatures.getTableFeature("appendOnly"))
                        .withFeature(TableFeatures.getTableFeature("invariants"))
                        .withFeature(TableFeatures.getTableFeature("checkConstraints"));
        Protocol normalized = featureProtocol.normalized();
        // Normalized back to legacy (1,3).
        assertEquals(1, normalized.getMinReaderVersion());
        assertEquals(3, normalized.getMinWriterVersion());
    }

    @Test
    void denormalizedExpandsLegacyToFeatureProtocol() {
        Protocol legacy = new Protocol(1, 3);
        Protocol denormalized = legacy.denormalized();
        assertEquals(1, denormalized.getMinReaderVersion());
        assertEquals(7, denormalized.getMinWriterVersion());
        assertTrue(denormalized.getWriterFeatures().contains("appendOnly"));
    }

    @Test
    void mergeUnionsFeatures() {
        Protocol a =
                new Protocol(1, 7)
                        .withFeature(TableFeatures.getTableFeature("appendOnly"));
        Protocol b =
                new Protocol(1, 7)
                        .withFeature(TableFeatures.getTableFeature("rowTracking"));
        Protocol merged = a.merge(b);
        assertTrue(merged.supportsFeature(TableFeatures.getTableFeature("appendOnly")));
        assertTrue(merged.supportsFeature(TableFeatures.getTableFeature("rowTracking")));
    }
}
