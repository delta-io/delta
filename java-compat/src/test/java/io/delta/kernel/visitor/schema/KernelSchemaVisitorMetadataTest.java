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

package io.delta.kernel.visitor.schema;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.VariantType;

import io.delta.kernel.util.BackendParameterized;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.jupiter.api.Test;

@BackendParameterized
class KernelSchemaVisitorMetadataTest {

    @Test
    void forwardsFieldMetadataAndUsesEmptyMetadataForSyntheticFields() {
        FieldMetadata nameMetadata =
            FieldMetadata.builder().putString("comment", "display name").build();
        FieldMetadata arrayMetadata =
            FieldMetadata.builder().putLong("generation", 7L).build();
        FieldMetadata mapMetadata =
            FieldMetadata.builder().putBoolean("indexed", true).build();
        FieldMetadata variantMetadata =
            FieldMetadata.builder().putString("kind", "flexible").build();
        StructType schema = new StructType()
            .add(new StructField("name", StringType.STRING, true, nameMetadata))
            .add(
                new StructField(
                    "items", new ArrayType(StringType.STRING, true), false, arrayMetadata))
            .add(
                new StructField(
                    "labels",
                    new MapType(StringType.STRING, StringType.STRING, true),
                    true,
                    mapMetadata))
            .add(new StructField("variant", VariantType.VARIANT, true, variantMetadata));
        List<FieldMetadata> visitedMetadata = new ArrayList<>();
        AtomicLong nextId = new AtomicLong(1);
        SchemaItemVisitor recordingVisitor =
            (SchemaItemVisitor)
                Proxy.newProxyInstance(
                    SchemaItemVisitor.class.getClassLoader(),
                    new Class<?>[] {SchemaItemVisitor.class},
                    (proxy, method, args) -> {
                        FieldMetadata metadata = (FieldMetadata) args[args.length - 1];
                        visitedMetadata.add(metadata);
                        return nextId.getAndIncrement();
                    });

        KernelSchemaVisitor.INSTANCE.visit(schema, recordingVisitor);

        assertEquals(
            List.of(
                nameMetadata,
                FieldMetadata.empty(),
                arrayMetadata,
                FieldMetadata.empty(),
                FieldMetadata.empty(),
                mapMetadata,
                FieldMetadata.empty(),
                FieldMetadata.empty(),
                FieldMetadata.empty(),
                variantMetadata,
                FieldMetadata.empty()),
            visitedMetadata);
    }
}
