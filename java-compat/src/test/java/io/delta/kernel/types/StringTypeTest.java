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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class StringTypeTest {

    @Test
    void defaultStringUsesSparkUtf8BinaryCollation() {
        assertTrue(StringType.STRING.getCollationIdentifier().isSparkUTF8BinaryCollation());
    }

    @Test
    void stringWithIdentifierConstructorPreservesCollation() {
        CollationIdentifier utf8Binary = CollationIdentifier.SPARK_UTF8_BINARY;
        StringType s = new StringType(utf8Binary);
        assertEquals(utf8Binary, s.getCollationIdentifier());
    }

    @Test
    void stringWithCollationNameConstructorParsesIdentifier() {
        StringType s = new StringType("SPARK.UTF8_BINARY");
        assertTrue(s.getCollationIdentifier().isSparkUTF8BinaryCollation());
    }

    @Test
    void stringTypesEqualWhenCollationsEqual() {
        StringType a = new StringType("SPARK.UTF8_BINARY");
        StringType b = new StringType(CollationIdentifier.SPARK_UTF8_BINARY);
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
    }

    @Test
    void stringIsEquivalentToAnyStringType() {
        // Per kernel semantics, equivalent() on StringType ignores collation.
        assertTrue(StringType.STRING.equivalent(new StringType("SPARK.UTF8_BINARY")));
        assertFalse(StringType.STRING.equivalent(IntegerType.INTEGER));
    }

    @Test
    void toJavaKernelTypeReturnsNarrowedJavaKernelType() {
        // Compile-time pin: the override on StringType.toJavaKernelType() narrows the return type
        // from DataType to StringType. If someone removes the override, this test stops
        // compiling -- which is the failure mode we want.
        kerneljvm.io.delta.kernel.types.StringType s = StringType.STRING.toJavaKernelType();
        org.junit.jupiter.api.Assertions.assertNotNull(s);
        // Round-tripping through the narrowed conversion preserves standalone equality.
        assertEquals(StringType.STRING, StringType.fromJavaKernelType(s));
    }
}
