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

package io.delta.kernel.internal.metadatadomain;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import io.delta.kernel.internal.rowtracking.RowTrackingMetadataDomain;
import java.util.Optional;
import org.junit.jupiter.api.Test;

import io.delta.kernel.util.BackendParameterized;

/**
 * Java port of the Java kernel reference suite {@code
 * io.delta.kernel.internal.metadatadomain.JsonMetadataDomainSuite} (Scala), pinning {@link
 * JsonMetadataDomain} JSON round-trips: empty Optionals are omitted on serialize, missing Optionals
 * become empty on deserialize, and the unintended {@code domainName} field is ignored on
 * deserialize.
 *
 * <p>The reference relies on a test-only fixture {@code TestJsonMetadataDomain} that is not shipped
 * standalone; it is inlined here as a nested class (same package, so it can reach the {@code
 * protected static} {@link JsonMetadataDomain#fromJsonConfiguration}). The reference suite
 * exercises only serialize/deserialize; it never calls {@code fromSnapshot(SnapshotImpl)}, so no
 * case is skipped.
 */
@BackendParameterized
public class JsonMetadataDomainParityTest {

    @Test
    void canBeSerializedDeserializedTestJsonMetadataDomain() {
        TestJsonMetadataDomain testMetadataDomain =
            new TestJsonMetadataDomain(Optional.of("value1"), Optional.empty(), 10);

        // Test the serialization, empty Optional fields should be omitted
        String config = testMetadataDomain.toJsonConfiguration();
        assertEquals("{\"field1\":\"value1\",\"field3\":10}", config);

        // Test the deserialization, missing Optional fields should be initialized as empty
        TestJsonMetadataDomain deserializedDomain =
            TestJsonMetadataDomain.fromJsonConfiguration(config);
        assertTrue(deserializedDomain.getField1().isPresent());
        assertEquals("value1", deserializedDomain.getField1().get());
        assertFalse(deserializedDomain.getField2().isPresent());
        assertEquals(10, deserializedDomain.getField3());
        assertTrue(deserializedDomain.equals(testMetadataDomain));
    }

    @Test
    void canBeSerializedDeserializedRowTrackingMetadataDomain() {
        // RowTrackingMetadataDomain is a production class with one field 'rowIdHighWaterMark'
        RowTrackingMetadataDomain rowTrackingMetadataDomain = new RowTrackingMetadataDomain(10);

        // Test the serialization
        String config = rowTrackingMetadataDomain.toJsonConfiguration();
        assertEquals("{\"rowIdHighWaterMark\":10}", config);

        // Test the deserialization
        RowTrackingMetadataDomain deserializedDomain =
            RowTrackingMetadataDomain.fromJsonConfiguration(config);
        assertEquals(10, deserializedDomain.getRowIdHighWaterMark());
        assertTrue(deserializedDomain.equals(rowTrackingMetadataDomain));
    }

    @Test
    void deserializationCanHandleExtraDomainNameField() {
        // Delta Spark has a bug where the serialized JSON includes an unintended 'domainName'
        // field. Delta Kernel can gracefully handle this because 'domainName' is annotated with
        // @JsonIgnore, so this field is ignored if encountered without throwing exception.
        //
        // This test explicitly verifies that the deserialization can handle input JSON both
        // with and without the 'domainName' field.

        // Test with TestJsonMetadataDomain
        String testJson1 = "{\"field3\":10}";
        String testJson2 = "{\"domainName\":\"testDomain\",\"field3\":10}";

        TestJsonMetadataDomain testMD1 = TestJsonMetadataDomain.fromJsonConfiguration(testJson1);
        TestJsonMetadataDomain testMD2 = TestJsonMetadataDomain.fromJsonConfiguration(testJson2);

        assertFalse(testMD1.getField1().isPresent());
        assertFalse(testMD1.getField2().isPresent());
        assertEquals(10, testMD1.getField3());
        assertEquals(testMD1, testMD2);

        // Also test with an actual production class - RowTrackingMetadataDomain
        String rowTrackingJson1 = "{\"rowIdHighWaterMark\":10}";
        String rowTrackingJson2 =
            "{\"domainName\":\"delta.rowTracking\",\"rowIdHighWaterMark\":10}";

        RowTrackingMetadataDomain rowTrackingMD1 =
            RowTrackingMetadataDomain.fromJsonConfiguration(rowTrackingJson1);
        RowTrackingMetadataDomain rowTrackingMD2 =
            RowTrackingMetadataDomain.fromJsonConfiguration(rowTrackingJson2);

        assertEquals(10, rowTrackingMD1.getRowIdHighWaterMark());
        assertEquals(rowTrackingMD1, rowTrackingMD2);
    }

    /**
     * Inlined equivalent of the reference test-only fixture {@code TestJsonMetadataDomain}: two
     * Optional fields and one primitive field.
     */
    public static final class TestJsonMetadataDomain extends JsonMetadataDomain {
        private final Optional<String> field1;
        private final Optional<String> field2;
        private final int field3;

        @JsonCreator
        public TestJsonMetadataDomain(
                @JsonProperty("field1") Optional<String> field1,
                @JsonProperty("field2") Optional<String> field2,
                @JsonProperty("field3") int field3) {
            this.field1 = field1;
            this.field2 = field2;
            this.field3 = field3;
        }

        @Override
        public String getDomainName() {
            return "testDomain";
        }

        public Optional<String> getField1() {
            return field1;
        }

        public Optional<String> getField2() {
            return field2;
        }

        public int getField3() {
            return field3;
        }

        public static TestJsonMetadataDomain fromJsonConfiguration(String json) {
            return JsonMetadataDomain.fromJsonConfiguration(json, TestJsonMetadataDomain.class);
        }

        @Override
        public boolean equals(Object obj) {
            if (obj instanceof TestJsonMetadataDomain) {
                TestJsonMetadataDomain other = (TestJsonMetadataDomain) obj;
                return field1.equals(other.field1)
                    && field2.equals(other.field2)
                    && field3 == other.field3;
            }
            return false;
        }

        // Not present in the reference fixture (which is not built under ErrorProne); added to
        // keep hashCode consistent with equals. Behavior-preserving for the ported cases.
        @Override
        public int hashCode() {
            return java.util.Objects.hash(field1, field2, field3);
        }
    }
}
