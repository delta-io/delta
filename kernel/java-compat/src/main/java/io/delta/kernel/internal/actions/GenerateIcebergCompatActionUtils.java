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

import io.delta.kernel.data.MapValue;
import io.delta.kernel.internal.jvm.data.MapValueAdapter;
import io.delta.kernel.data.Row;
import io.delta.kernel.internal.jvm.data.RowAdapter;
import io.delta.kernel.statistics.DataFileStatistics;
import io.delta.kernel.types.StructType;

import java.util.Optional;

/**
 * Drop-in wrapper for {@code io.delta.kernel.internal.actions.GenerateIcebergCompatActionUtils}.
 *
 * <p>Callers invoke {@link #createRemoveFileRowWithExtendedFileMetadata} to
 * fabricate rows; the Row, MapValue, StructType, and DeletionVectorDescriptor
 * parameters are converted to their shaded kernel forms before the call.
 *
 */
public final class GenerateIcebergCompatActionUtils {

    private GenerateIcebergCompatActionUtils() {}

    public static Row createRemoveFileRowWithExtendedFileMetadata(
            String path,
            long deletionTimestamp,
            boolean dataChange,
            MapValue partitionValues,
            long size,
            Optional<DataFileStatistics> stats,
            StructType physicalSchema,
            Optional<Long> baseRowId,
            Optional<Long> defaultRowCommitVersion,
            Optional<DeletionVectorDescriptor> deletionVector) {
        kerneljvm.io.delta.kernel.data.Row shadedRow =
                kerneljvm.io.delta.kernel.internal.actions.GenerateIcebergCompatActionUtils
                        .createRemoveFileRowWithExtendedFileMetadata(
                                path,
                                deletionTimestamp,
                                dataChange,
                                partitionValues == null ? null : MapValueAdapter.unwrap(partitionValues),
                                size,
                                stats.map(DataFileStatistics::toJavaKernel),
                                physicalSchema == null ? null : physicalSchema.toJavaKernelType(),
                                baseRowId,
                                defaultRowCommitVersion,
                                deletionVector.map(DeletionVectorDescriptor::toJavaKernel));
        return RowAdapter.wrap(shadedRow);
    }
}
