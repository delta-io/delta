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
import io.delta.kernel.internal.TableConfig;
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

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/** Helpers for reading and constructing the transaction-state {@link Row}. */
public final class TransactionStateRow {

    public static final StructType SCHEMA =
        new StructType()
            .add("logicalSchemaString", StringType.STRING)
            .add("physicalSchemaString", StringType.STRING)
            .add("partitionColumns", new ArrayType(StringType.STRING, false /* containsNull */))
            .add(
                "configuration",
                new MapType(
                    StringType.STRING, StringType.STRING, false /* valueContainsNull */))
            .add("tablePath", StringType.STRING)
            .add("maxRetries", IntegerType.INTEGER)
            .add("protocol", Protocol.FULL_SCHEMA);

    private static final Map<String, Integer> COL_NAME_TO_ORDINAL =
        IntStream.range(0, SCHEMA.length())
            .boxed()
            .collect(Collectors.toMap(i -> SCHEMA.at(i).getName(), i -> i));

    private TransactionStateRow() {}

    /** Build the transaction-state row from Metadata, Protocol, table path, and max retries. */
    public static Row of(
            Metadata metadata,
            Protocol protocol,
            String tablePath,
            int maxRetries) {
        Objects.requireNonNull(metadata, "metadata");
        Objects.requireNonNull(protocol, "protocol");
        HashMap<Integer, Object> valueMap = new HashMap<>();
        valueMap.put(
            COL_NAME_TO_ORDINAL.get("logicalSchemaString"), metadata.getSchemaString());
        valueMap.put(
            COL_NAME_TO_ORDINAL.get("physicalSchemaString"),
            metadata.getPhysicalSchema().toJson());
        valueMap.put(
            COL_NAME_TO_ORDINAL.get("partitionColumns"), metadata.getPartitionColumns());
        valueMap.put(
            COL_NAME_TO_ORDINAL.get("configuration"),
            VectorUtils.stringStringMapValue(metadata.getConfiguration()));
        valueMap.put(COL_NAME_TO_ORDINAL.get("tablePath"), tablePath);
        valueMap.put(COL_NAME_TO_ORDINAL.get("maxRetries"), maxRetries);
        valueMap.put(COL_NAME_TO_ORDINAL.get("protocol"), protocol.toRow());
        return new GenericRow(SCHEMA, valueMap);
    }

    public static StructType getLogicalSchema(Row transactionState) {
        String serializedSchema =
            transactionState.getString(COL_NAME_TO_ORDINAL.get("logicalSchemaString"));
        return DataTypeJsonSerDe.deserializeStructType(serializedSchema);
    }

    public static StructType getPhysicalSchema(Row transactionState) {
        String serializedSchema =
            transactionState.getString(COL_NAME_TO_ORDINAL.get("physicalSchemaString"));
        return DataTypeJsonSerDe.deserializeStructType(serializedSchema);
    }

    public static Map<String, String> getConfiguration(Row transactionState) {
        return VectorUtils.toJavaMap(
            transactionState.getMap(COL_NAME_TO_ORDINAL.get("configuration")));
    }

    public static boolean isIcebergCompatV2Enabled(Row transactionState) {
        return Boolean.parseBoolean(
            getConfiguration(transactionState)
                .getOrDefault(TableConfig.ICEBERG_COMPAT_V2_ENABLED.getKey(), "false"));
    }

    public static boolean isIcebergCompatV3Enabled(Row transactionState) {
        return Boolean.parseBoolean(
            getConfiguration(transactionState)
                .getOrDefault(TableConfig.ICEBERG_COMPAT_V3_ENABLED.getKey(), "false"));
    }

    public static ColumnMapping.ColumnMappingMode getColumnMappingMode(Row transactionState) {
        return ColumnMapping.getColumnMappingMode(getConfiguration(transactionState));
    }

    public static List<String> getPartitionColumnsList(Row transactionState) {
        return VectorUtils.toJavaList(
            transactionState.getArray(COL_NAME_TO_ORDINAL.get("partitionColumns")));
    }

    public static String getTablePath(Row transactionState) {
        return transactionState.getString(COL_NAME_TO_ORDINAL.get("tablePath"));
    }

    public static int getMaxRetries(Row transactionState) {
        return transactionState.getInt(COL_NAME_TO_ORDINAL.get("maxRetries"));
    }

    /** @return protocol embedded in the transaction state. */
    public static Protocol getProtocol(Row transactionState) {
        Row protocolRow = transactionState.getStruct(COL_NAME_TO_ORDINAL.get("protocol"));
        return Protocol.fromRow(protocolRow);
    }
}
