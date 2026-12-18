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

import io.delta.kernel.data.ArrayValue;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.MapValue;
import io.delta.kernel.internal.util.VectorUtils;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

/**
 * Tests the standalone {@link Metadata} value type. Uses the nine-argument constructor (which
 * mirrors the shaded kernel's constructor but takes wrapper {@link Format} / {@link StructType}
 * + plain {@link java.util.List} / {@link Map}) for setup, exercising the same public path
 * that {@code SnapshotImpl.getMetadata()} uses.
 */
@BackendParameterized
public class MetadataTest {

    private static Metadata buildMetadata(
            String id,
            StructType schema,
            Map<String, String> configuration,
            java.util.List<String> partitionColumns) {
        return new Metadata(
                id,
                Optional.empty(),
                Optional.empty(),
                new Format(),
                schema.toJson(),
                schema,
                partitionColumns,
                Optional.of(1234L),
                configuration);
    }

    @Test
    void accessorsReturnWrappedTypes() {
        StructType schema =
                new StructType()
                        .add("id", IntegerType.INTEGER, false)
                        .add("name", StringType.STRING, true);
        Map<String, String> config = new HashMap<>();
        config.put("delta.columnMapping.mode", "name");

        Metadata md =
                buildMetadata(
                        "uuid-1234", schema, config, java.util.Collections.singletonList("id"));

        assertEquals("uuid-1234", md.getId());
        assertEquals(Optional.empty(), md.getName());
        assertEquals(Optional.empty(), md.getDescription());
        assertEquals("parquet", md.getFormat().getProvider());
        assertEquals(schema, md.getSchema());
        assertTrue(md.getSchemaString().contains("\"id\""));
        assertEquals(Optional.of(1234L), md.getCreatedTime());
        assertEquals("name", md.getConfiguration().get("delta.columnMapping.mode"));
    }

    @Test
    void withReplacedConfigurationReturnsNewWrapper() {
        StructType schema = new StructType().add("id", IntegerType.INTEGER, false);
        Metadata original =
                buildMetadata(
                        "uuid",
                        schema,
                        Collections.singletonMap("a", "1"),
                        Collections.emptyList());
        Map<String, String> updated = new HashMap<>();
        updated.put("b", "2");
        Metadata changed = original.withReplacedConfiguration(updated);

        assertEquals("1", original.getConfiguration().get("a"));
        assertFalse(original.getConfiguration().containsKey("b"));
        assertEquals("2", changed.getConfiguration().get("b"));
        assertFalse(changed.getConfiguration().containsKey("a"));
    }

    @Test
    void withMergedConfigurationUnionsEntries() {
        StructType schema = new StructType().add("id", IntegerType.INTEGER, false);
        Metadata original =
                buildMetadata(
                        "uuid",
                        schema,
                        Collections.singletonMap("a", "1"),
                        Collections.emptyList());
        Metadata merged =
                original.withMergedConfiguration(Collections.singletonMap("b", "2"));
        assertEquals("1", merged.getConfiguration().get("a"));
        assertEquals("2", merged.getConfiguration().get("b"));
    }

    @Test
    void withConfigurationKeysUnsetRemovesKeys() {
        StructType schema = new StructType().add("id", IntegerType.INTEGER, false);
        Map<String, String> config = new HashMap<>();
        config.put("a", "1");
        config.put("b", "2");
        Metadata original = buildMetadata("uuid", schema, config, Collections.emptyList());
        Metadata stripped =
                original.withConfigurationKeysUnset(Collections.singleton("a"));
        assertFalse(stripped.getConfiguration().containsKey("a"));
        assertEquals("2", stripped.getConfiguration().get("b"));
    }

    @Test
    void withNewSchemaReturnsWrapperWithNewSchema() {
        StructType original = new StructType().add("id", IntegerType.INTEGER, false);
        StructType replacement = new StructType().add("other", StringType.STRING, true);
        Metadata md =
                buildMetadata("uuid", original, Collections.emptyMap(), Collections.emptyList());
        Metadata changed = md.withNewSchema(replacement);
        assertEquals(replacement, changed.getSchema());
        assertEquals(original, md.getSchema());
    }

    @Test
    void getPartitionColNamesLowercasesEntries() {
        StructType schema = new StructType().add("ID", IntegerType.INTEGER, false);
        Metadata md =
                buildMetadata(
                        "uuid",
                        schema,
                        Collections.emptyMap(),
                        Collections.singletonList("ID"));
        assertTrue(md.getPartitionColNames().contains("id"));
    }

    @Test
    void getDataSchemaExcludesPartitionColumns() {
        StructType schema =
                new StructType()
                        .add("id", IntegerType.INTEGER, false)
                        .add("name", StringType.STRING, true);
        Metadata md =
                buildMetadata(
                        "uuid",
                        schema,
                        Collections.emptyMap(),
                        Collections.singletonList("id"));
        StructType data = md.getDataSchema();
        assertEquals(1, data.length());
        assertEquals("name", data.fieldNames().get(0));
    }

    @Test
    void filterOutUnchangedPropertiesDropsMatches() {
        StructType schema = new StructType().add("id", IntegerType.INTEGER, false);
        Metadata md =
                buildMetadata(
                        "uuid",
                        schema,
                        Collections.singletonMap("a", "1"),
                        Collections.emptyList());
        Map<String, String> newProps = new HashMap<>();
        newProps.put("a", "1"); // unchanged
        newProps.put("b", "2"); // new
        Map<String, String> filtered = md.filterOutUnchangedProperties(newProps);
        assertFalse(filtered.containsKey("a"));
        assertEquals("2", filtered.get("b"));
    }

    @Test
    void constructorTreatsNullPartitionColumnsAsEmpty() {
        StructType schema = new StructType().add("id", IntegerType.INTEGER, false);
        Metadata md =
                new Metadata(
                        "uuid",
                        Optional.empty(),
                        Optional.empty(),
                        new Format(),
                        schema.toJson(),
                        schema,
                        null,
                        Optional.empty(),
                        Collections.emptyMap());
        assertTrue(md.getPartitionColNames().isEmpty());
    }

    @Test
    void constructorTreatsNullConfigurationAsEmpty() {
        StructType schema = new StructType().add("id", IntegerType.INTEGER, false);
        Metadata md =
                new Metadata(
                        "uuid",
                        Optional.empty(),
                        Optional.empty(),
                        new Format(),
                        schema.toJson(),
                        schema,
                        Collections.emptyList(),
                        Optional.empty(),
                        null);
        assertTrue(md.getConfiguration().isEmpty());
    }

    @Test
    void vectorConstructorTreatsEmptyValuesWithNullVectorsAsEmpty() {
        StructType schema = new StructType().add("id", IntegerType.INTEGER, false);
        ArrayValue emptyPartitionColumns =
                new ArrayValue() {
                    @Override
                    public int getSize() {
                        return 0;
                    }

                    @Override
                    public ColumnVector getElements() {
                        return null;
                    }
                };
        MapValue emptyConfiguration =
                new MapValue() {
                    @Override
                    public int getSize() {
                        return 0;
                    }

                    @Override
                    public ColumnVector getKeys() {
                        return null;
                    }

                    @Override
                    public ColumnVector getValues() {
                        return null;
                    }
                };

        Metadata md =
                new Metadata(
                        "uuid",
                        Optional.empty(),
                        Optional.empty(),
                        new Format(),
                        schema.toJson(),
                        schema,
                        emptyPartitionColumns,
                        Optional.empty(),
                        emptyConfiguration);

        assertTrue(md.getPartitionColNames().isEmpty());
        assertTrue(md.getConfiguration().isEmpty());
    }

    @Test
    void vectorConstructorDecodesNonEmptyValues() {
        StructType schema = new StructType().add("ID", IntegerType.INTEGER, false);
        Map<String, String> config = new HashMap<>();
        config.put("delta.columnMapping.mode", "name");

        Metadata md =
                new Metadata(
                        "uuid",
                        Optional.empty(),
                        Optional.empty(),
                        new Format(),
                        schema.toJson(),
                        schema,
                        VectorUtils.buildArrayValue(
                                Collections.singletonList("ID"), StringType.STRING),
                        Optional.empty(),
                        VectorUtils.stringStringMapValue(config));

        assertEquals(Collections.singleton("id"), md.getPartitionColNames());
        assertEquals("name", md.getConfiguration().get("delta.columnMapping.mode"));
    }

    @Test
    void javaSerializationRoundTripsAllFields() throws Exception {
        StructType schema =
                new StructType()
                        .add("id", IntegerType.INTEGER, false)
                        .add("name", StringType.STRING, true);
        Map<String, String> config = new HashMap<>();
        config.put("delta.enableDeletionVectors", "true");
        Metadata original =
                new Metadata(
                        "uuid-1234",
                        Optional.of("table name"),
                        Optional.of("table description"),
                        new Format(),
                        schema.toJson(),
                        schema,
                        Collections.singletonList("id"),
                        Optional.of(1234L),
                        config);

        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(original);
        }
        Metadata roundTripped;
        try (ObjectInputStream in =
                new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            roundTripped = (Metadata) in.readObject();
        }

        assertEquals(original, roundTripped);
        assertEquals(Optional.of("table name"), roundTripped.getName());
        assertEquals(Optional.of("table description"), roundTripped.getDescription());
        assertEquals(Optional.of(1234L), roundTripped.getCreatedTime());
        assertEquals(schema, roundTripped.getSchema());
        assertEquals(config, roundTripped.getConfiguration());
        assertEquals(Collections.singleton("id"), roundTripped.getPartitionColNames());
    }
}
