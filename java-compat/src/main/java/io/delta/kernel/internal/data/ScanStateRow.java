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

package io.delta.kernel.internal.data;

import io.delta.kernel.data.Row;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.types.DataTypeJsonSerDe;
import io.delta.kernel.internal.util.ColumnMapping;
import io.delta.kernel.internal.util.VectorUtils;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;

import java.net.URI;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/** Helpers for reading and constructing the scan-state {@link Row}. */
public final class ScanStateRow {

    private static final StructType SCHEMA =
        new StructType()
            .add("configuration", new MapType(StringType.STRING, StringType.STRING, false))
            .add("logicalSchemaJson", StringType.STRING)
            .add("physicalSchemaJson", StringType.STRING)
            .add("partitionColumns", new ArrayType(StringType.STRING, false))
            .add("minReaderVersion", IntegerType.INTEGER)
            .add("minWriterVersion", IntegerType.INTEGER)
            .add("tablePath", StringType.STRING);

    private static final Map<String, Integer> COL_NAME_TO_ORDINAL =
        IntStream.range(0, SCHEMA.length())
            .boxed()
            .collect(Collectors.toMap(i -> SCHEMA.at(i).getName(), i -> i));

    private ScanStateRow() {}

    /** Compose a scan-state {@link Row} from Metadata, Protocol, schemas, and table path. */
    public static Row of(
            Metadata metadata,
            Protocol protocol,
            String logicalSchemaJson,
            String physicalSchemaJson,
            String tablePath) {
        Objects.requireNonNull(metadata, "metadata");
        Objects.requireNonNull(protocol, "protocol");
        HashMap<Integer, Object> valueMap = new HashMap<>();
        valueMap.put(
            COL_NAME_TO_ORDINAL.get("configuration"),
            VectorUtils.stringStringMapValue(metadata.getConfiguration()));
        valueMap.put(COL_NAME_TO_ORDINAL.get("logicalSchemaJson"), logicalSchemaJson);
        valueMap.put(COL_NAME_TO_ORDINAL.get("physicalSchemaJson"), physicalSchemaJson);
        valueMap.put(
            COL_NAME_TO_ORDINAL.get("partitionColumns"), metadata.getPartitionColumns());
        valueMap.put(
            COL_NAME_TO_ORDINAL.get("minReaderVersion"), protocol.getMinReaderVersion());
        valueMap.put(
            COL_NAME_TO_ORDINAL.get("minWriterVersion"), protocol.getMinWriterVersion());
        valueMap.put(COL_NAME_TO_ORDINAL.get("tablePath"), tablePath);
        return new GenericRow(SCHEMA, valueMap);
    }

    public static StructType getPhysicalDataReadSchema(Row scanState) {
        String serializedSchema =
            scanState.getString(COL_NAME_TO_ORDINAL.get("physicalSchemaJson"));
        return DataTypeJsonSerDe.deserializeStructType(serializedSchema);
    }

    public static StructType getLogicalSchema(Row scanState) {
        String serializedSchema =
            scanState.getString(COL_NAME_TO_ORDINAL.get("logicalSchemaJson"));
        return DataTypeJsonSerDe.deserializeStructType(serializedSchema);
    }

    public static List<String> getPartitionColumns(Row scanState) {
        return VectorUtils.toJavaList(
            scanState.getArray(COL_NAME_TO_ORDINAL.get("partitionColumns")));
    }

    public static Map<String, String> getConfiguration(Row scanState) {
        return VectorUtils.toJavaMap(
            scanState.getMap(COL_NAME_TO_ORDINAL.get("configuration")));
    }

    public static ColumnMapping.ColumnMappingMode getColumnMappingMode(Row scanState) {
        return ColumnMapping.getColumnMappingMode(getConfiguration(scanState));
    }

    /**
     * Get the table root as a Hadoop {@link org.apache.hadoop.fs.Path} from a scan state row.
     */
    public static org.apache.hadoop.fs.Path getTableRoot(Row scanState) {
        String tablePath = scanState.getString(COL_NAME_TO_ORDINAL.get("tablePath"));
        // Normalize the URI to `file:/abs/path` so Path.toUri().toString() matches
        // `new File(...).toURI()` -- see io.delta.kernel.internal.util.FileUris.
        return new org.apache.hadoop.fs.Path(
            io.delta.kernel.internal.util.FileUris.normalize(URI.create(tablePath)));
    }
}
