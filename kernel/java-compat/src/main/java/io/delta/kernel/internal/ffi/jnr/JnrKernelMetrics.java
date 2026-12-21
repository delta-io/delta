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

package io.delta.kernel.internal.ffi.jnr;

import io.delta.unified_kernel.metrics.MetricEvent;
import io.delta.kernel.metrics.KernelMetricEvent;
import java.util.Objects;
import java.util.function.Consumer;

/** Converts Rust-shaped metric events to the Java Kernel metrics API. */
public final class JnrKernelMetrics {
    private JnrKernelMetrics() {}

    public static void bind(Consumer<KernelMetricEvent> consumer) {
        Objects.requireNonNull(consumer, "consumer");
        io.delta.unified_kernel.metrics.KernelMetrics.bind(event -> consumer.accept(toJava(event)));
    }

    static KernelMetricEvent toJava(MetricEvent event) {
        Objects.requireNonNull(event, "event");
        if (event instanceof MetricEvent.ScanPlanGenerationCompleted value) {
            return new KernelMetricEvent.ScanPlanGenerationCompleted(
                KernelMetricEvent.ScanPlanOutcome.valueOf(value.outcome().name()),
                value.durationNs(), value.numPlanNodes(), value.totalJsonBytes(),
                value.totalParquetBytes(), value.operationId(), value.correlationId());
        }
        if (event instanceof MetricEvent.LogSegmentLoadSuccess value) {
            return new KernelMetricEvent.LogSegmentLoadSuccess(
                    KernelMetricEvent.TableType.valueOf(value.tableType().name()),
                    KernelMetricEvent.LoadType.valueOf(value.loadType().name()),
                    value.durationNs(),
                    value.numCommitFiles(),
                    value.numCheckpointFiles(),
                    value.numCompactionFiles(),
                    value.hasCrc(),
                    value.crcVersionsBehind(),
                    value.operationId(),
                    value.correlationId());
        }
        if (event instanceof MetricEvent.LogSegmentLoadFailure value) {
            return new KernelMetricEvent.LogSegmentLoadFailure(
                    KernelMetricEvent.TableType.valueOf(value.tableType().name()),
                    KernelMetricEvent.LoadType.valueOf(value.loadType().name()),
                    value.durationNs(),
                    value.operationId(),
                    value.correlationId());
        }
        if (event instanceof MetricEvent.ProtocolMetadataLoadSuccess value) {
            return new KernelMetricEvent.ProtocolMetadataLoadSuccess(
                    KernelMetricEvent.TableType.valueOf(value.tableType().name()),
                    KernelMetricEvent.LoadType.valueOf(value.loadType().name()),
                    KernelMetricEvent.ProtocolMetadataSource.valueOf(value.source().name()),
                    value.durationNs(),
                    value.operationId(),
                    value.correlationId());
        }
        if (event instanceof MetricEvent.ProtocolMetadataLoadFailure value) {
            return new KernelMetricEvent.ProtocolMetadataLoadFailure(
                    KernelMetricEvent.TableType.valueOf(value.tableType().name()),
                    KernelMetricEvent.LoadType.valueOf(value.loadType().name()),
                    value.durationNs(),
                    value.operationId(),
                    value.correlationId());
        }
        if (event instanceof MetricEvent.SnapshotBuildSuccess value) {
            return new KernelMetricEvent.SnapshotBuildSuccess(
                    KernelMetricEvent.TableType.valueOf(value.tableType().name()),
                    KernelMetricEvent.LoadType.valueOf(value.loadType().name()),
                    value.durationNs(),
                    value.version(),
                    value.operationId(),
                    value.correlationId());
        }
        if (event instanceof MetricEvent.SnapshotBuildFailure value) {
            return new KernelMetricEvent.SnapshotBuildFailure(
                    KernelMetricEvent.TableType.valueOf(value.tableType().name()),
                    KernelMetricEvent.LoadType.valueOf(value.loadType().name()),
                    value.durationNs(),
                    value.operationId(),
                    value.correlationId());
        }
        if (event instanceof MetricEvent.SnapshotExternalized) {
            return new KernelMetricEvent.SnapshotExternalized();
        }
        if (event instanceof MetricEvent.SnapshotInternalized) {
            return new KernelMetricEvent.SnapshotInternalized();
        }
        if (event instanceof MetricEvent.TransactionCommitSuccess value) {
            return new KernelMetricEvent.TransactionCommitSuccess(
                    KernelMetricEvent.TableType.valueOf(value.tableType().name()),
                    value.numAddFiles(),
                    value.numRemoveFiles(),
                    value.numDvUpdates(),
                    value.addFilesBytes(),
                    value.removeFilesBytes(),
                    value.prepareDurationNs(),
                    value.committerDurationNs(),
                    value.totalDurationNs());
        }
        if (event instanceof MetricEvent.TransactionCommitFailure value) {
            return new KernelMetricEvent.TransactionCommitFailure(
                    KernelMetricEvent.TableType.valueOf(value.tableType().name()),
                    KernelMetricEvent.CommitFailureReason.valueOf(value.reason().name()));
        }
        if (event instanceof MetricEvent.DomainMetadataLoadSuccess value) {
            return new KernelMetricEvent.DomainMetadataLoadSuccess(value.fromCache(),
                value.numDomainsReturned(), value.durationNs(), value.operationId(),
                value.correlationId());
        }
        if (event instanceof MetricEvent.DomainMetadataLoadFailure value) {
            return new KernelMetricEvent.DomainMetadataLoadFailure(
                value.operationId(), value.correlationId());
        }
        if (event instanceof MetricEvent.SetTransactionLoadSuccess value) {
            return new KernelMetricEvent.SetTransactionLoadSuccess(
                    value.fromCache(),
                    value.found(),
                    value.durationNs());
        }
        if (event instanceof MetricEvent.SetTransactionLoadFailure value) {
            return new KernelMetricEvent.SetTransactionLoadFailure();
        }
        if (event instanceof MetricEvent.CrcReadSuccess value) {
            return new KernelMetricEvent.CrcReadSuccess(value.bytesRead(), value.durationNs(),
                value.operationId(), value.correlationId());
        }
        if (event instanceof MetricEvent.CrcReadFailure value) {
            return new KernelMetricEvent.CrcReadFailure(
                value.operationId(), value.correlationId());
        }
        if (event instanceof MetricEvent.LastCheckpointReadCompleted value) {
            return new KernelMetricEvent.LastCheckpointReadCompleted(
                KernelMetricEvent.LastCheckpointReadOutcome.valueOf(value.outcome().name()),
                value.durationNs(), value.operationId(), value.correlationId());
        }
        if (event instanceof MetricEvent.CheckpointWriteSuccess value) {
            KernelMetricEvent.CheckpointWriteOutcome outcome;
            if (value.outcome() instanceof MetricEvent.CheckpointWriteOutcome.Written written) {
                var s = written.stats();
                outcome = new KernelMetricEvent.CheckpointWriteOutcome.Written(
                    new KernelMetricEvent.CheckpointWriteStats(s.bytesWritten(), s.numAddFiles(),
                        s.numRemoveFiles(), s.numActions(), s.numSidecars()));
            } else {
                outcome = new KernelMetricEvent.CheckpointWriteOutcome.AlreadyExists();
            }
            return new KernelMetricEvent.CheckpointWriteSuccess(outcome,
                KernelMetricEvent.CheckpointWriteMode.valueOf(value.mode().name()),
                value.durationNs());
        }
        if (event instanceof MetricEvent.CheckpointWriteFailure value) {
            return new KernelMetricEvent.CheckpointWriteFailure(
                KernelMetricEvent.CheckpointWriteMode.valueOf(value.mode().name()),
                value.durationNs());
        }
        if (event instanceof MetricEvent.ChecksumWriteSuccess value) {
            KernelMetricEvent.ChecksumWriteOutcome outcome = value.outcome()
                instanceof MetricEvent.ChecksumWriteOutcome.Written written
                    ? new KernelMetricEvent.ChecksumWriteOutcome.Written(written.bytesWritten())
                    : new KernelMetricEvent.ChecksumWriteOutcome.AlreadyExists();
            return new KernelMetricEvent.ChecksumWriteSuccess(outcome,
                KernelMetricEvent.ChecksumWriteResolutionMode.valueOf(
                    value.resolutionMode().name()),
                value.durationNs());
        }
        if (event instanceof MetricEvent.ChecksumWriteFailure value) {
            return new KernelMetricEvent.ChecksumWriteFailure(
                KernelMetricEvent.ChecksumWriteResolutionMode.valueOf(
                    value.resolutionMode().name()),
                value.durationNs());
        }
        if (event instanceof MetricEvent.JsonReadCompleted value) {
            return new KernelMetricEvent.JsonReadCompleted(
                    value.numFiles(),
                    value.bytesRead());
        }
        if (event instanceof MetricEvent.ParquetReadCompleted value) {
            return new KernelMetricEvent.ParquetReadCompleted(
                    value.numFiles(),
                    value.bytesRead());
        }
        if (event instanceof MetricEvent.ScanMetadataCompleted value) {
            return new KernelMetricEvent.ScanMetadataCompleted(
                    KernelMetricEvent.TableType.valueOf(value.tableType().name()),
                    KernelMetricEvent.ScanType.valueOf(value.scanType().name()),
                    value.durationNs(),
                    value.numAddFilesSeen(),
                    value.numAddFilesSeenFromDeltaFiles(),
                    value.numSelectedAddFiles(),
                    value.selectedAddFilesBytes(),
                    value.numRemoveFilesSeenFromDeltaFiles(),
                    value.numNonFileActions(),
                    value.numPredicateFiltered(),
                    value.peakHashSetSize(),
                    value.dedupVisitorTimeNs(),
                    value.actionTransformTimeNs(),
                    value.predicateEvalTimeNs(),
                    value.operationId(),
                    value.correlationId());
        }
        if (event instanceof MetricEvent.StorageListCompleted value) {
            return new KernelMetricEvent.StorageListCompleted(
                    value.durationNs(),
                    value.numFiles());
        }
        if (event instanceof MetricEvent.StorageReadCompleted value) {
            return new KernelMetricEvent.StorageReadCompleted(
                    value.durationNs(),
                    value.numFiles(),
                    value.bytesRead());
        }
        if (event instanceof MetricEvent.StorageCopyCompleted value) {
            return new KernelMetricEvent.StorageCopyCompleted(
                    value.durationNs());
        }
        throw new IllegalArgumentException("Unsupported metric event: " + event);
    }
}
