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

package io.delta.kernel.types;

import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class CollationIdentifierTest {

    @Test
    void sparkUtf8BinaryAccessorsMatchKernelDefaults() {
        CollationIdentifier id = CollationIdentifier.SPARK_UTF8_BINARY;
        assertEquals("SPARK", id.getProvider());
        assertEquals("UTF8_BINARY", id.getName());
        assertEquals(Optional.empty(), id.getVersion());
        assertTrue(id.isSparkUTF8BinaryCollation());
    }

    @Test
    void fromStringParsesProviderAndName() {
        CollationIdentifier id = CollationIdentifier.fromString("SPARK.UTF8_BINARY");
        assertEquals("SPARK", id.getProvider());
        assertEquals("UTF8_BINARY", id.getName());
        assertEquals(Optional.empty(), id.getVersion());
        assertEquals(CollationIdentifier.SPARK_UTF8_BINARY, id);
    }

    @Test
    void fromStringParsesVersionWhenPresent() {
        CollationIdentifier id = CollationIdentifier.fromString("ICU.EN_US.1_0");
        assertEquals("ICU", id.getProvider());
        assertEquals("EN_US", id.getName());
        assertEquals(Optional.of("1_0"), id.getVersion());
        assertFalse(id.isSparkUTF8BinaryCollation());
    }

    @Test
    void toStringIncludesVersionWhenPresent() {
        assertEquals("SPARK.UTF8_BINARY", CollationIdentifier.SPARK_UTF8_BINARY.toString());
        assertEquals(
                "ICU.EN_US.1_0",
                CollationIdentifier.fromString("ICU.EN_US.1_0").toString());
    }

    @Test
    void toStringWithoutVersionStripsVersion() {
        assertEquals(
                "ICU.EN_US",
                CollationIdentifier.fromString("ICU.EN_US.1_0").toStringWithoutVersion());
    }

    @Test
    void equalityMatchesProviderNameAndVersion() {
        CollationIdentifier a = CollationIdentifier.fromString("SPARK.UTF8_BINARY");
        CollationIdentifier b = CollationIdentifier.fromString("spark.utf8_binary");
        // Kernel upper-cases provider and name; both normalize to SPARK.UTF8_BINARY.
        // Note: kernel's CollationIdentifier overrides equals() but not hashCode(),
        // so hash consistency across equal values is not guaranteed.
        assertEquals(a, b);

        CollationIdentifier c = CollationIdentifier.fromString("ICU.EN_US");
        assertFalse(a.equals(c));
    }

    @Test
    void toJavaKernelTypeReturnsJavaKernelCollation() {
        kerneljvm.io.delta.kernel.types.CollationIdentifier javaKernelCollation =
                CollationIdentifier.SPARK_UTF8_BINARY.toJavaKernelType();
        assertEquals("SPARK", javaKernelCollation.getProvider());
    }
}
