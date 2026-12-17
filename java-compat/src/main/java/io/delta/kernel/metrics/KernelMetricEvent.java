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

package io.delta.kernel.metrics;

import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

/**
 * A structured metric event emitted by Delta Kernel.
 * Log-segment, protocol/metadata, and snapshot-build events from one snapshot build share an
 * operation ID; each scan-metadata replay has its own. An absent or empty native correlation ID
 * becomes {@link Optional#empty()}. Correlation IDs come from the operation's caller.
 */
@SuppressWarnings("SelfAssignment") // Error Prone misreads assignments in compact constructors.
public sealed interface KernelMetricEvent {
    enum TableType {
        PATH_BASED,
        CATALOG_MANAGED
    }

    enum LoadType {
        FULL,
        INCREMENTAL,
        SNAPSHOT_HINT,
        UNKNOWN
    }

    enum ProtocolMetadataSource {
        CRC_AT_TARGET,
        CRC_ADVANCED_BY_REPLAY,
        CRC_SEEDED_PM_ONLY_REPLAY,
        FULL_REPLAY,
        UNKNOWN
    }

    enum CommitFailureReason {
        CONFLICT,
        RETRYABLE_IO,
        ERROR
    }

    enum ScanType {
        SEQUENTIAL,
        PARALLEL,
        FULL
    }

    record LogSegmentLoadSuccess(
            TableType tableType,
            LoadType loadType,
            long durationNs,
            long numCommitFiles,
            long numCheckpointFiles,
            long numCompactionFiles,
            boolean hasCrc,
            long crcVersionsBehind,
            UUID operationId,
            Optional<String> correlationId)
            implements KernelMetricEvent {
        public LogSegmentLoadSuccess {
            tableType = Objects.requireNonNull(tableType, "tableType");
            loadType = Objects.requireNonNull(loadType, "loadType");
            nonNegative(durationNs, "durationNs");
            nonNegative(numCommitFiles, "numCommitFiles");
            nonNegative(numCheckpointFiles, "numCheckpointFiles");
            nonNegative(numCompactionFiles, "numCompactionFiles");
            nonNegative(crcVersionsBehind, "crcVersionsBehind");
            operationId = Objects.requireNonNull(operationId, "operationId");
            correlationId = Objects.requireNonNull(correlationId, "correlationId");
        }
    }

    record LogSegmentLoadFailure(
            TableType tableType,
            LoadType loadType,
            long durationNs,
            UUID operationId,
            Optional<String> correlationId)
            implements KernelMetricEvent {
        public LogSegmentLoadFailure {
            tableType = Objects.requireNonNull(tableType, "tableType");
            loadType = Objects.requireNonNull(loadType, "loadType");
            operationId = Objects.requireNonNull(operationId, "operationId");
            correlationId = Objects.requireNonNull(correlationId, "correlationId");
        }
    }

    record ProtocolMetadataLoadSuccess(
            TableType tableType,
            LoadType loadType,
            ProtocolMetadataSource source,
            long durationNs,
            UUID operationId,
            Optional<String> correlationId)
            implements KernelMetricEvent {
        public ProtocolMetadataLoadSuccess {
            tableType = Objects.requireNonNull(tableType, "tableType");
            loadType = Objects.requireNonNull(loadType, "loadType");
            source = Objects.requireNonNull(source, "source");
            nonNegative(durationNs, "durationNs");
            operationId = Objects.requireNonNull(operationId, "operationId");
            correlationId = Objects.requireNonNull(correlationId, "correlationId");
        }
    }

    record ProtocolMetadataLoadFailure(
            TableType tableType,
            LoadType loadType,
            long durationNs,
            UUID operationId,
            Optional<String> correlationId)
            implements KernelMetricEvent {
        public ProtocolMetadataLoadFailure {
            tableType = Objects.requireNonNull(tableType, "tableType");
            loadType = Objects.requireNonNull(loadType, "loadType");
            operationId = Objects.requireNonNull(operationId, "operationId");
            correlationId = Objects.requireNonNull(correlationId, "correlationId");
        }
    }

    record SnapshotBuildSuccess(
            TableType tableType,
            LoadType loadType,
            long durationNs,
            long version,
            UUID operationId,
            Optional<String> correlationId)
            implements KernelMetricEvent {
        public SnapshotBuildSuccess {
            nonNegative(version, "version");
            tableType = Objects.requireNonNull(tableType, "tableType");
            loadType = Objects.requireNonNull(loadType, "loadType");
            nonNegative(durationNs, "durationNs");
            operationId = Objects.requireNonNull(operationId, "operationId");
            correlationId = Objects.requireNonNull(correlationId, "correlationId");
        }
    }

    record SnapshotBuildFailure(
            TableType tableType,
            LoadType loadType,
            long durationNs,
            UUID operationId,
            Optional<String> correlationId)
            implements KernelMetricEvent {
        public SnapshotBuildFailure {
            tableType = Objects.requireNonNull(tableType, "tableType");
            loadType = Objects.requireNonNull(loadType, "loadType");
            operationId = Objects.requireNonNull(operationId, "operationId");
            correlationId = Objects.requireNonNull(correlationId, "correlationId");
        }
    }

    /**
     * Emitted when a Snapshot wrapper releases its native reference and retains Java fields.
     * Independent native owners may still retain the Snapshot. Not emitted for calls on an
     * already externalized wrapper, busy attempts, or failed exports.
     */
    record SnapshotExternalized() implements KernelMetricEvent {}

    /**
     * Emitted when a Snapshot wrapper reconstructs its native state from a hint.
     * Not emitted when already resident or when reconstruction fails.
     */
    record SnapshotInternalized() implements KernelMetricEvent {}

    record TransactionCommitSuccess(
            TableType tableType,
            long numAddFiles,
            long numRemoveFiles,
            long numDvUpdates,
            long addFilesBytes,
            long removeFilesBytes,
            long prepareDurationNs,
            long committerDurationNs,
            long totalDurationNs) implements KernelMetricEvent {
        public TransactionCommitSuccess {
            tableType = Objects.requireNonNull(tableType, "tableType");
            nonNegative(numAddFiles, "numAddFiles");
            nonNegative(numRemoveFiles, "numRemoveFiles");
            nonNegative(numDvUpdates, "numDvUpdates");
            nonNegative(addFilesBytes, "addFilesBytes");
            nonNegative(removeFilesBytes, "removeFilesBytes");
            nonNegative(prepareDurationNs, "prepareDurationNs");
            nonNegative(committerDurationNs, "committerDurationNs");
            nonNegative(totalDurationNs, "totalDurationNs");
        }
    }

    record TransactionCommitFailure(TableType tableType, CommitFailureReason reason)
            implements KernelMetricEvent {
        public TransactionCommitFailure {
            tableType = Objects.requireNonNull(tableType, "tableType");
            reason = Objects.requireNonNull(reason, "reason");
        }
    }

    record DomainMetadataLoadSuccess(boolean fromCache, long numDomainsReturned, long durationNs,
        UUID operationId, Optional<String> correlationId) implements KernelMetricEvent {
        public DomainMetadataLoadSuccess {
            Objects.requireNonNull(operationId, "operationId");
            Objects.requireNonNull(correlationId, "correlationId");
            nonNegative(numDomainsReturned, "numDomainsReturned");
            nonNegative(durationNs, "durationNs");
        }
    }

    record DomainMetadataLoadFailure(UUID operationId, Optional<String> correlationId)
        implements KernelMetricEvent {
        public DomainMetadataLoadFailure {
            Objects.requireNonNull(operationId, "operationId");
            Objects.requireNonNull(correlationId, "correlationId");
        }
    }

    record SetTransactionLoadSuccess(boolean fromCache, boolean found, long durationNs)
            implements KernelMetricEvent {
        public SetTransactionLoadSuccess {
            nonNegative(durationNs, "durationNs");
        }
    }

    record SetTransactionLoadFailure() implements KernelMetricEvent {}

    record CrcReadSuccess(long bytesRead, long durationNs, UUID operationId,
        Optional<String> correlationId)
        implements KernelMetricEvent {
        public CrcReadSuccess {
            Objects.requireNonNull(operationId, "operationId");
            Objects.requireNonNull(correlationId, "correlationId");
            nonNegative(bytesRead, "bytesRead");
            nonNegative(durationNs, "durationNs");
        }
    }

    record CrcReadFailure(UUID operationId, Optional<String> correlationId)
        implements KernelMetricEvent {
        public CrcReadFailure {
            Objects.requireNonNull(operationId, "operationId");
            Objects.requireNonNull(correlationId, "correlationId");
        }
    }

    /** Result of reading and validating the last-checkpoint hint. */
    enum LastCheckpointReadOutcome { SUCCESS, NOT_FOUND, INVALID, ERROR, UNKNOWN, UNRECOGNIZED }

    /** Checkpoint format and sidecar-writing path selected during a call. */
    enum CheckpointWriteMode {
        NOT_ATTEMPTED, V1, V2_WITHOUT_SIDECARS, V2_WITH_SIDECARS, UNRECOGNIZED
    }

    /** CRC construction path selected during a checksum write. */
    enum ChecksumWriteResolutionMode { FULL, INCREMENTAL, CACHED, NOT_ATTEMPTED, UNRECOGNIZED }

    /** Result of reading and validating the last-checkpoint hint, including failed attempts. */
    record LastCheckpointReadCompleted(LastCheckpointReadOutcome outcome, long durationNs,
        UUID operationId, Optional<String> correlationId) implements KernelMetricEvent {
        /** Creates an event; duration preserves the native unsigned 64-bit value. */
        public LastCheckpointReadCompleted {
            Objects.requireNonNull(operationId, "operationId");
            Objects.requireNonNull(correlationId, "correlationId");
            Objects.requireNonNull(outcome, "outcome");
        }
    }

    /** Byte and action counts from a successful checkpoint write, as unsigned u64 values. */
    record CheckpointWriteStats(long bytesWritten, long numAddFiles, long numRemoveFiles,
            long numActions, long numSidecars) {}

    /** Whether the checkpoint was written or already existed at the selected version. */
    sealed interface CheckpointWriteOutcome {
        /** A newly written checkpoint, including zero-valued measurements. */
        record Written(CheckpointWriteStats stats) implements CheckpointWriteOutcome {
            /** Creates a written outcome with its measurements. */
            public Written { Objects.requireNonNull(stats, "stats"); }
        }

        /** A checkpoint already existed, so this call did not write one. */
        record AlreadyExists() implements CheckpointWriteOutcome {}
    }

    /** Successful checkpoint call; duration excludes hint publication and snapshot construction. */
    record CheckpointWriteSuccess(CheckpointWriteOutcome outcome, CheckpointWriteMode mode,
            long durationNs) implements KernelMetricEvent {
        /** Creates an event with its selected write path and unsigned nanosecond duration. */
        public CheckpointWriteSuccess {
            Objects.requireNonNull(outcome, "outcome");
            Objects.requireNonNull(mode, "mode");
        }
    }

    /** Failed checkpoint call, retaining the selected path even if data was already written. */
    record CheckpointWriteFailure(CheckpointWriteMode mode, long durationNs)
            implements KernelMetricEvent {
        /** Creates an event with an unsigned nanosecond duration. */
        public CheckpointWriteFailure { Objects.requireNonNull(mode, "mode"); }
    }

    /** Whether this call wrote the CRC or found one already present. */
    sealed interface ChecksumWriteOutcome {
        /** A newly written CRC and its exact unsigned UTF-8 byte count. */
        record Written(long bytesWritten) implements ChecksumWriteOutcome {}

        /** A CRC already existed, including a concurrent writer winning the storage race. */
        record AlreadyExists() implements ChecksumWriteOutcome {}
    }

    /** Successful checksum call, with unsigned wall-clock nanoseconds from entry to return. */
    record ChecksumWriteSuccess(ChecksumWriteOutcome outcome,
            ChecksumWriteResolutionMode resolutionMode, long durationNs)
            implements KernelMetricEvent {
        /** Creates an event retaining the selected CRC construction path. */
        public ChecksumWriteSuccess {
            Objects.requireNonNull(outcome, "outcome");
            Objects.requireNonNull(resolutionMode, "resolutionMode");
        }
    }

    /** Failed checksum call; storage may already contain the CRC if reconstruction failed. */
    record ChecksumWriteFailure(ChecksumWriteResolutionMode resolutionMode, long durationNs)
            implements KernelMetricEvent {
        /** Creates an event with an unsigned wall-clock nanosecond duration. */
        public ChecksumWriteFailure { Objects.requireNonNull(resolutionMode, "resolutionMode"); }
    }

    record JsonReadCompleted(long numFiles, long bytesRead) implements KernelMetricEvent {
        public JsonReadCompleted {
            nonNegative(numFiles, "numFiles");
            nonNegative(bytesRead, "bytesRead");
        }
    }

    record ParquetReadCompleted(long numFiles, long bytesRead) implements KernelMetricEvent {
        public ParquetReadCompleted {
            nonNegative(numFiles, "numFiles");
            nonNegative(bytesRead, "bytesRead");
        }
    }

    /** Whether declarative metadata planning produced a plan, an empty result, or failed. */
    enum ScanPlanOutcome { PLAN, EMPTY, ERROR, UNRECOGNIZED }

    /** Query-attributed summary of declarative metadata plan generation, including failures. */
    record ScanPlanGenerationCompleted(ScanPlanOutcome outcome, long durationNs,
        long numPlanNodes, long totalJsonBytes, long totalParquetBytes,
        UUID operationId, Optional<String> correlationId) implements KernelMetricEvent {
        /** Counters and duration preserve native unsigned 64-bit values. */
        public ScanPlanGenerationCompleted {
            Objects.requireNonNull(outcome, "outcome");
            Objects.requireNonNull(operationId, "operationId");
            Objects.requireNonNull(correlationId, "correlationId");
        }
    }

    record ScanMetadataCompleted(
            TableType tableType,
            ScanType scanType,
            long durationNs,
            long numAddFilesSeen,
            long numAddFilesSeenFromDeltaFiles,
            long numSelectedAddFiles,
            long selectedAddFilesBytes,
            long numRemoveFilesSeenFromDeltaFiles,
            long numNonFileActions,
            long numPredicateFiltered,
            long peakHashSetSize,
            long dedupVisitorTimeNs,
            long actionTransformTimeNs,
            long predicateEvalTimeNs,
            UUID operationId,
            Optional<String> correlationId)
            implements KernelMetricEvent {
        public ScanMetadataCompleted {
            tableType = Objects.requireNonNull(tableType, "tableType");
            scanType = Objects.requireNonNull(scanType, "scanType");
            nonNegative(durationNs, "durationNs");
            nonNegative(numAddFilesSeen, "numAddFilesSeen");
            nonNegative(numAddFilesSeenFromDeltaFiles, "numAddFilesSeenFromDeltaFiles");
            nonNegative(numSelectedAddFiles, "numSelectedAddFiles");
            nonNegative(selectedAddFilesBytes, "selectedAddFilesBytes");
            nonNegative(numRemoveFilesSeenFromDeltaFiles, "numRemoveFilesSeenFromDeltaFiles");
            nonNegative(numNonFileActions, "numNonFileActions");
            nonNegative(numPredicateFiltered, "numPredicateFiltered");
            nonNegative(peakHashSetSize, "peakHashSetSize");
            nonNegative(dedupVisitorTimeNs, "dedupVisitorTimeNs");
            nonNegative(actionTransformTimeNs, "actionTransformTimeNs");
            nonNegative(predicateEvalTimeNs, "predicateEvalTimeNs");
            operationId = Objects.requireNonNull(operationId, "operationId");
            correlationId = Objects.requireNonNull(correlationId, "correlationId");
        }
    }

    record StorageListCompleted(long durationNs, long numFiles) implements KernelMetricEvent {
        public StorageListCompleted {
            nonNegative(durationNs, "durationNs");
            nonNegative(numFiles, "numFiles");
        }
    }

    record StorageReadCompleted(long durationNs, long numFiles, long bytesRead)
            implements KernelMetricEvent {
        public StorageReadCompleted {
            nonNegative(durationNs, "durationNs");
            nonNegative(numFiles, "numFiles");
            nonNegative(bytesRead, "bytesRead");
        }
    }

    record StorageCopyCompleted(long durationNs) implements KernelMetricEvent {
        public StorageCopyCompleted {
            nonNegative(durationNs, "durationNs");
        }
    }

    private static void nonNegative(long value, String name) {
        if (value < 0) {
            throw new IllegalArgumentException(name + " must be non-negative");
        }
    }
}
