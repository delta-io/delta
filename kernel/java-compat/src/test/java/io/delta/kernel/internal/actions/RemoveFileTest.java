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

import io.delta.kernel.data.Row;
import io.delta.kernel.internal.jvm.data.RowAdapter;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class RemoveFileTest {

    private static Row buildRemoveFileWrapperRow(String path, boolean dataChange) {
        Map<Integer, Object> fields = new HashMap<>();
        kerneljvm.io.delta.kernel.types.StructType schema =
                kerneljvm.io.delta.kernel.internal.actions.RemoveFile.FULL_SCHEMA;
        fields.put(schema.indexOf("path"), path);
        fields.put(schema.indexOf("dataChange"), dataChange);
        return RowAdapter.wrap(
                new kerneljvm.io.delta.kernel.internal.data.GenericRow(schema, fields));
    }

    @Test
    void constructorFromWrapperRowAndAccessorsWork() {
        RemoveFile remove = new RemoveFile(buildRemoveFileWrapperRow("deleted/file.parquet", true));
        assertEquals("deleted/file.parquet", remove.getPath());
        assertTrue(remove.getDataChange());
        assertFalse(remove.getDeletionTimestamp().isPresent());
        assertFalse(remove.getSize().isPresent());
        assertFalse(remove.getPartitionValues().isPresent());
        assertFalse(remove.getDeletionVector().isPresent());
    }

    @Test
    void dataChangeFalseIsForwarded() {
        RemoveFile remove = new RemoveFile(buildRemoveFileWrapperRow("opt/file.parquet", false));
        assertFalse(remove.getDataChange());
    }

    @Test
    void wrapperRemoveFileIsNotAssignableToShaded() {
        RemoveFile remove = new RemoveFile(buildRemoveFileWrapperRow("/f", true));
        Object asObject = remove;
        assertFalse(
                asObject
                        instanceof kerneljvm.io.delta.kernel.internal.actions.RemoveFile,
                "wrapper RemoveFile must not be assignable to shaded RemoveFile so the shade"
                        + " boundary stays hard");
    }
}
