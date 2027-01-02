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

package io.delta.kernel;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.delta.kernel.CommitSummary.SchemaChange;
import io.delta.unified_kernel.CommitSummary.SchemaChange.AddColumn;
import io.delta.unified_kernel.CommitSummary.SchemaChange.ChangeColumnType;
import io.delta.unified_kernel.CommitSummary.SchemaChange.DropColumn;
import io.delta.unified_kernel.CommitSummary.SchemaChange.RenameColumn;
import io.delta.unified_kernel.CommitSummary.SchemaChange.SetNotNull;
import io.delta.unified_kernel.CommitSummary.SchemaChange.SetNullable;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;

/** The Unified Kernel kinds of schema change are imported by their names, as in CommitSummary. */
class CommitSummariesTest {
    private static final List<String> PATH = List.of("tags", "element");
    /** A nested type as kernel-rs serializes it, with column mapping metadata on its field. */
    private static final String NESTED_JSON = "{\"type\":\"array\",\"elementType\":"
        + "{\"type\":\"struct\",\"fields\":[{\"name\":\"x\",\"type\":\"integer\","
        + "\"nullable\":true,\"metadata\":{\"delta.columnMapping.id\":5}}]},"
        + "\"containsNull\":false}";

    @Test
    void everyFactAndEveryKindOfSchemaChangeKeepsItsValue() {
        // The type JSON arrives as kernel-rs wrote it, including kernel-rs' File type and the
        // qualifier of an interval type.
        io.delta.unified_kernel.CommitSummaries unified =
            new io.delta.unified_kernel.CommitSummaries(List.of(
                new io.delta.unified_kernel.CommitSummary(
                    7, 1234, List.of("part"), true, false, List.of(
                        new AddColumn(PATH, false),
                        new DropColumn(PATH),
                        new RenameColumn(PATH, "labels"),
                        new ChangeColumnType(PATH, "\"integer\"", "\"long\""),
                        new ChangeColumnType(PATH, NESTED_JSON, "\"string\""),
                        new ChangeColumnType(PATH, "\"file\"", "\"binary\""),
                        new ChangeColumnType(
                            PATH, "\"interval day\"", "\"interval day to hour\""),
                        new SetNullable(PATH),
                        new SetNotNull(PATH)),
                    Optional.of(true), OptionalLong.of(2), OptionalLong.of(3),
                    Optional.of("WRITE"), Optional.of(Map.of("numFiles", "2"))),
                // The facts that are unknown stay unknown.
                new io.delta.unified_kernel.CommitSummary(
                    8, 1235, List.of(), false, true, List.of(), Optional.empty(),
                    OptionalLong.empty(), OptionalLong.empty(), Optional.empty(),
                    Optional.empty())));

        assertEquals(
            new CommitSummaries(List.of(
                new CommitSummary(
                    7, 1234, List.of("part"), true, false, List.of(
                        new SchemaChange.AddColumn(PATH, false),
                        new SchemaChange.DropColumn(PATH),
                        new SchemaChange.RenameColumn(PATH, "labels"),
                        new SchemaChange.ChangeColumnType(PATH, "\"integer\"", "\"long\""),
                        new SchemaChange.ChangeColumnType(PATH, NESTED_JSON, "\"string\""),
                        new SchemaChange.ChangeColumnType(PATH, "\"file\"", "\"binary\""),
                        new SchemaChange.ChangeColumnType(
                            PATH, "\"interval day\"", "\"interval day to hour\""),
                        new SchemaChange.SetNullable(PATH),
                        new SchemaChange.SetNotNull(PATH)),
                    Optional.of(true), OptionalLong.of(2), OptionalLong.of(3),
                    Optional.of("WRITE"), Optional.of(Map.of("numFiles", "2"))),
                new CommitSummary(
                    8, 1235, List.of(), false, true, List.of(), Optional.empty(),
                    OptionalLong.empty(), OptionalLong.empty(), Optional.empty(),
                    Optional.empty()))),
            CommitSummaries.fromKernel(unified));
    }
}
