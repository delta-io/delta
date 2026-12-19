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

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class DomainMetadataTest {

    @Test
    void exposesDomainConfigurationAndRemovedFlag() {
        DomainMetadata dm = new DomainMetadata("delta.rowTracking", "{\"k\":1}", false);
        assertEquals("delta.rowTracking", dm.getDomain());
        assertEquals("{\"k\":1}", dm.getConfiguration());
        assertFalse(dm.isRemoved());
    }

    @Test
    void removedProducesTombstonePreservingDomainAndConfiguration() {
        DomainMetadata active = new DomainMetadata("myDomain", "cfg", false);
        DomainMetadata tombstone = active.removed();
        assertTrue(tombstone.isRemoved());
        assertEquals("myDomain", tombstone.getDomain());
        assertEquals("cfg", tombstone.getConfiguration());
        // The original is unchanged -- removed() returns a copy.
        assertFalse(active.isRemoved());
    }

    @Test
    void removedRejectsAnExistingTombstone() {
        DomainMetadata tombstone = new DomainMetadata("myDomain", "cfg", true);
        assertThrows(IllegalArgumentException.class, tombstone::removed);
    }

    @Test
    void nullConfigurationIsRejected() {
        assertThrows(
                NullPointerException.class,
                () -> new DomainMetadata("myDomain", null, false));
    }

    @Test
    void nullDomainIsRejected() {
        assertThrows(
                NullPointerException.class,
                () -> new DomainMetadata(null, "cfg", false));
    }

    @Test
    void domainClassificationPredicatesForwardToKernel() {
        assertTrue(DomainMetadata.isUserControlledDomain("myDomain"));
        assertFalse(DomainMetadata.isUserControlledDomain("delta.rowTracking"));
        // Case-insensitive on the `delta.` prefix.
        assertFalse(DomainMetadata.isUserControlledDomain("DELTA.rowTracking"));
        assertTrue(DomainMetadata.isSystemDomainSupportedSetFromTxn("delta.rowTracking"));
        assertFalse(DomainMetadata.isSystemDomainSupportedSetFromTxn("delta.clustering"));
    }

    @Test
    void equalityMatchesAllThreeFields() {
        DomainMetadata a = new DomainMetadata("d", "cfg", false);
        DomainMetadata b = new DomainMetadata("d", "cfg", false);
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertFalse(a.equals(new DomainMetadata("other", "cfg", false)));
        assertFalse(a.equals(new DomainMetadata("d", "otherCfg", false)));
        assertFalse(a.equals(new DomainMetadata("d", "cfg", true)));
    }

    @Test
    void roundTripsThroughTheJavaKernelType() {
        DomainMetadata dm = new DomainMetadata("d", "cfg", false);
        assertEquals(dm, DomainMetadata.fromJavaKernel(dm.toJavaKernel()));
    }

    @Test
    void fromJavaKernelNullReturnsNull() {
        assertNull(DomainMetadata.fromJavaKernel(null));
    }
}
