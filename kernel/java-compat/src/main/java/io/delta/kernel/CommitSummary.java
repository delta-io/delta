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

import io.delta.unified_kernel.CommitSummary.SchemaChange.AddColumn;
import io.delta.unified_kernel.CommitSummary.SchemaChange.ChangeColumnType;
import io.delta.unified_kernel.CommitSummary.SchemaChange.DropColumn;
import io.delta.unified_kernel.CommitSummary.SchemaChange.RenameColumn;
import io.delta.unified_kernel.CommitSummary.SchemaChange.SetNotNull;
import io.delta.unified_kernel.CommitSummary.SchemaChange.SetNullable;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * What one commit of a {@link CommitRange} did to its table, independent of how the table's log
 * records it. An empty optional means that the fact is unknown; it never means zero or false.
 *
 * @param version the commit's version
 * @param timestamp the commit's timestamp in milliseconds since the epoch: its in-commit
 *     timestamp if in-commit timestamps are enabled on the table as of the commit, and otherwise
 *     the modification time of its commit file
 * @param partitionColumns the logical names of the table's partition columns as of the commit
 * @param partitionColumnsChanged whether the commit changed the table's partition columns: their
 *     names or their order. Under column mapping, a change of their names may be a rename, which
 *     leaves the layout of the data files as it was. The table's first commit, version 0,
 *     reports a change if the table is partitioned
 * @param rowTrackingEnabled whether row tracking is enabled on the table as of the commit
 * @param schemaChanges the changes the commit made to the schema; empty if it made none. A commit
 *     after which earlier data files may no longer be readable as the table's columns reports
 *     every top-level column as a {@link SchemaChange.DropColumn} and a
 *     {@link SchemaChange.AddColumn}. The table's first commit, version 0, reports every
 *     top-level column as added: no table precedes it, and no data file is older than it
 * @param hasDataChange whether the commit changed the table's data
 * @param numAddedFiles the number of files the commit added, data-changing or not
 * @param numRemovedFiles the number of files the commit removed, data-changing or not
 * @param operation the commit's operation name exactly as its writer recorded it
 * @param operationMetrics the operation's metrics as its writer recorded them, unparsed
 */
public record CommitSummary(
        long version,
        long timestamp,
        List<String> partitionColumns,
        boolean partitionColumnsChanged,
        boolean rowTrackingEnabled,
        List<SchemaChange> schemaChanges,
        Optional<Boolean> hasDataChange,
        OptionalLong numAddedFiles,
        OptionalLong numRemovedFiles,
        Optional<String> operation,
        Optional<Map<String, String>> operationMetrics) {

    public CommitSummary {
        partitionColumns = List.copyOf(partitionColumns);
        schemaChanges = List.copyOf(schemaChanges);
        operationMetrics = operationMetrics.map(
            metrics -> Collections.unmodifiableMap(new LinkedHashMap<>(metrics)));
    }

    /** Copies a Unified Kernel summary into the drop-in types. */
    public static CommitSummary fromKernel(io.delta.unified_kernel.CommitSummary value) {
        return new CommitSummary(
            value.version(),
            value.timestamp(),
            value.partitionColumns(),
            value.partitionColumnsChanged(),
            value.rowTrackingEnabled(),
            value.schemaChanges().stream().map(CommitSummary::schemaChange).toList(),
            value.hasDataChange(),
            value.numAddedFiles(),
            value.numRemovedFiles(),
            value.operation(),
            value.operationMetrics());
    }

    /**
     * Copies a Unified Kernel schema change. The simple names {@code AddColumn} and so on are the
     * imported Unified Kernel kinds; the drop-in kinds are written as {@code SchemaChange.Name}.
     */
    private static SchemaChange schemaChange(
            io.delta.unified_kernel.CommitSummary.SchemaChange change) {
        if (change instanceof AddColumn added) {
            return new SchemaChange.AddColumn(added.column(), added.nullable());
        }
        if (change instanceof DropColumn dropped) {
            return new SchemaChange.DropColumn(dropped.column());
        }
        if (change instanceof RenameColumn renamed) {
            return new SchemaChange.RenameColumn(renamed.column(), renamed.newName());
        }
        if (change instanceof ChangeColumnType changed) {
            return new SchemaChange.ChangeColumnType(
                changed.column(), changed.oldDataTypeJson(), changed.newDataTypeJson());
        }
        if (change instanceof SetNullable nullable) {
            return new SchemaChange.SetNullable(nullable.column());
        }
        if (change instanceof SetNotNull notNull) {
            return new SchemaChange.SetNotNull(notNull.column());
        }
        // The Unified Kernel type is sealed, so this is unreachable until it gains a kind.
        throw new IllegalStateException("unknown schema change: " + change);
    }

    /**
     * A change that a commit made to the schema of its table. Every kind of change is a record
     * of its own, which holds what that kind of change reports.
     *
     * <p>{@link #column()} is the path of the changed field, in the field names from before the
     * commit. The path segments {@code element}, {@code key}, and {@code value} address the
     * element of an array and the key and value of a map.
     *
     * <p>A later version of kernel-rs can report kinds of change that are not listed here.
     * Summarizing a commit with such a change fails instead of leaving the change out.
     */
    public sealed interface SchemaChange {

        /** The path of the changed field. */
        List<String> column();

        /**
         * A column or nested field was added. A struct added with all its fields is one change.
         *
         * @param column the path of the struct that received the field, followed by the name of
         *     the added field
         * @param nullable whether the added field is nullable
         */
        record AddColumn(List<String> column, boolean nullable) implements SchemaChange {
            public AddColumn {
                column = List.copyOf(column);
            }
        }

        /**
         * A column or nested field was removed. A struct removed with all its fields is one
         * change.
         */
        record DropColumn(List<String> column) implements SchemaChange {
            public DropColumn {
                column = List.copyOf(column);
            }
        }

        /** A column or nested field was renamed to {@code newName}. */
        record RenameColumn(List<String> column, String newName) implements SchemaChange {
            public RenameColumn {
                column = List.copyOf(column);
            }
        }

        /**
         * The type of a column, nested field, array element, or map key or value changed. The
         * types are Delta type JSON, the format of the table's schema in the Delta log, exactly
         * as kernel-rs serializes them.
         *
         * @param oldDataTypeJson the type before the commit
         * @param newDataTypeJson the type after the commit
         */
        record ChangeColumnType(
                List<String> column, String oldDataTypeJson, String newDataTypeJson)
                implements SchemaChange {
            public ChangeColumnType {
                column = List.copyOf(column);
            }
        }

        /** A NOT NULL column, nested field, array element, or map value became nullable. */
        record SetNullable(List<String> column) implements SchemaChange {
            public SetNullable {
                column = List.copyOf(column);
            }
        }

        /** A nullable column, nested field, array element, or map value became NOT NULL. */
        record SetNotNull(List<String> column) implements SchemaChange {
            public SetNotNull {
                column = List.copyOf(column);
            }
        }
    }
}
