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
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StructType;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class ScanStateRowTest {

    @Test
    void ofBuildsRowFromLocalMetadataAndProtocol() {
        StructType schema = new StructType().add("id", IntegerType.INTEGER, false);
        Metadata metadata = new Metadata(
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
        String logical = schema.toJson();
        String physical = schema.toJson();

        Row state = ScanStateRow.of(
            metadata, protocol, logical, physical, "file:/tmp/table");

        assertNotNull(state.getSchema());
        assertEquals(logical, ScanStateRow.getLogicalSchema(state).toJson());
        assertEquals(physical, ScanStateRow.getPhysicalDataReadSchema(state).toJson());
        assertEquals(Collections.singletonList("id"), ScanStateRow.getPartitionColumns(state));
        assertEquals("none", ScanStateRow.getConfiguration(state).get("delta.columnMapping.mode"));
        assertEquals(
            "file:/tmp/table",
            ScanStateRow.getTableRoot(state).toUri().toString());
    }
}
