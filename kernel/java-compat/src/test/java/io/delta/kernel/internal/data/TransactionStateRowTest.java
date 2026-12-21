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
import io.delta.kernel.internal.actions.Format;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.util.ColumnMapping;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StructType;

import io.delta.kernel.util.BackendParameterized;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

@BackendParameterized
public class TransactionStateRowTest {

    @Test
    void ofRoundTripsStateValues() {
        StructType schema = new StructType().add("id", IntegerType.INTEGER, false);
        Metadata metadata =
                new Metadata(
                        "uuid",
                        Optional.empty(),
                        Optional.empty(),
                        new Format(),
                        schema.toJson(),
                        schema,
                        Collections.singletonList("id"),
                        Optional.of(1L),
                        Collections.singletonMap("delta.columnMapping.mode", "none"));
        Protocol protocol = new Protocol(1, 2);

        Row state = TransactionStateRow.of(metadata, protocol, "file:/tmp/table", 5);

        assertEquals(schema, TransactionStateRow.getLogicalSchema(state));
        assertEquals(schema, TransactionStateRow.getPhysicalSchema(state));
        assertEquals(
                Collections.singletonMap("delta.columnMapping.mode", "none"),
                TransactionStateRow.getConfiguration(state));
        assertEquals(
                Collections.singletonList("id"),
                TransactionStateRow.getPartitionColumnsList(state));
        assertEquals("file:/tmp/table", TransactionStateRow.getTablePath(state));
        assertEquals(5, TransactionStateRow.getMaxRetries(state));
        assertEquals(
                ColumnMapping.ColumnMappingMode.NONE,
                TransactionStateRow.getColumnMappingMode(state));
        assertFalse(TransactionStateRow.isIcebergCompatV2Enabled(state));
        assertFalse(TransactionStateRow.isIcebergCompatV3Enabled(state));
        assertEquals(1, TransactionStateRow.getProtocol(state).getMinReaderVersion());
        assertEquals(2, TransactionStateRow.getProtocol(state).getMinWriterVersion());
    }
}
