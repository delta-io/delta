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

package io.delta.kernel.internal.checksum;

import io.delta.kernel.internal.actions.DomainMetadata;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.actions.SetTransaction;
import io.delta.kernel.metrics.FileSizeHistogramResult;

import io.delta.unified_kernel.Snapshot;
import io.delta.unified_kernel.snapshot.Add;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/** Compatibility view of the complete immutable CRC retained by Unified Kernel. */
public final class Crc {
    public enum FileStatsStateKind { COMPLETE, INDETERMINATE }
    public enum CollectionStateKind { COMPLETE, PARTIAL }

    /** File statistics and their completeness at the CRC version. */
    public static final class FileStatsState {
        private final io.delta.unified_kernel.snapshot.Crc.FileStatsState value;

        private FileStatsState(io.delta.unified_kernel.snapshot.Crc.FileStatsState value) {
            this.value = Objects.requireNonNull(value, "value");
        }

        public static FileStatsState complete(
                long numFiles, long tableSizeBytes,
                Optional<FileSizeHistogramResult> histogram) {
            return new FileStatsState(io.delta.unified_kernel.snapshot.Crc.FileStatsState.complete(
                numFiles, tableSizeBytes, histogram.map(FileSizeHistogramResult::toKernel)));
        }

        public static FileStatsState indeterminate() {
            return new FileStatsState(
                io.delta.unified_kernel.snapshot.Crc.FileStatsState.indeterminate());
        }

        public FileStatsStateKind getKind() {
            return FileStatsStateKind.valueOf(value.getKind().name());
        }
        public long getTableSizeBytes() { return value.getTableSizeBytes(); }
        public long getNumFiles() { return value.getNumFiles(); }
        public Optional<FileSizeHistogramResult> getFileSizeHistogram() {
            return value.getFileSizeHistogram().map(FileSizeHistogramResult::fromKernel);
        }
    }

    /** SetTransaction actions and whether the collection is complete. */
    public static final class SetTransactionState {
        private final io.delta.unified_kernel.snapshot.Crc.SetTransactionState value;

        public SetTransactionState(CollectionStateKind kind, List<SetTransaction> transactions) {
            this(new io.delta.unified_kernel.snapshot.Crc.SetTransactionState(
                io.delta.unified_kernel.snapshot.Crc.CollectionStateKind.valueOf(kind.name()),
                transactions.stream().map(SetTransaction::toKernel).toList()));
        }

        private SetTransactionState(
            io.delta.unified_kernel.snapshot.Crc.SetTransactionState value) {
            this.value = Objects.requireNonNull(value, "value");
        }

        public CollectionStateKind getKind() {
            return CollectionStateKind.valueOf(value.getKind().name());
        }
        public List<SetTransaction> getTransactions() {
            return value.getTransactions().stream().map(SetTransaction::fromKernel).toList();
        }
    }

    /** DomainMetadata actions and whether the collection is complete. */
    public static final class DomainMetadataState {
        private final io.delta.unified_kernel.snapshot.Crc.DomainMetadataState value;

        public DomainMetadataState(CollectionStateKind kind, List<DomainMetadata> domains) {
            this(new io.delta.unified_kernel.snapshot.Crc.DomainMetadataState(
                io.delta.unified_kernel.snapshot.Crc.CollectionStateKind.valueOf(kind.name()),
                domains.stream().map(DomainMetadata::toKernel).toList()));
        }

        private DomainMetadataState(
            io.delta.unified_kernel.snapshot.Crc.DomainMetadataState value) {
            this.value = Objects.requireNonNull(value, "value");
        }

        public CollectionStateKind getKind() {
            return CollectionStateKind.valueOf(value.getKind().name());
        }
        public List<DomainMetadata> getDomainMetadata() {
            return value.getDomainMetadata().stream().map(DomainMetadata::fromKernel).toList();
        }
    }

    /** Deleted-record-count histogram state from a CRC. */
    public static final class DeletedRecordCountsHistogram {
        private final io.delta.unified_kernel.snapshot.Crc.DeletedRecordCountsHistogram value;

        public DeletedRecordCountsHistogram(long[] counts) {
            this(new io.delta.unified_kernel.snapshot.Crc.DeletedRecordCountsHistogram(counts));
        }

        private DeletedRecordCountsHistogram(
                io.delta.unified_kernel.snapshot.Crc.DeletedRecordCountsHistogram value) {
            this.value = Objects.requireNonNull(value, "value");
        }

        public long[] getDeletedRecordCounts() { return value.getDeletedRecordCounts(); }
    }

    private final io.delta.unified_kernel.snapshot.Crc value;

    private Crc(io.delta.unified_kernel.snapshot.Crc value) {
        this.value = Objects.requireNonNull(value, "value");
    }

    /** Wraps complete CRC state, including fields with no compatibility accessor. */
    public static Crc fromKernel(io.delta.unified_kernel.snapshot.Crc value) {
        return new Crc(value);
    }

    /** Returns the complete underlying CRC without rebuilding its collections. */
    public io.delta.unified_kernel.snapshot.Crc toKernel() { return value; }

    public static Builder builder(long version) { return new Builder(version); }
    public long getVersion() { return value.getVersion(); }
    public Metadata getMetadata() { return Metadata.fromKernel(value.getMetadata()); }
    public Protocol getProtocol() { return Protocol.fromKernel(value.getProtocol()); }
    public FileStatsState getFileStatsState() {
        return new FileStatsState(value.getFileStatsState());
    }
    public OptionalLong getInCommitTimestamp() { return value.getInCommitTimestamp(); }
    public SetTransactionState getSetTransactionState() {
        return new SetTransactionState(value.getSetTransactionState());
    }
    public DomainMetadataState getDomainMetadataState() {
        return new DomainMetadataState(value.getDomainMetadataState());
    }
    public Optional<String> getTxnId() { return value.getTxnId(); }
    public OptionalLong getNumDeletedRecords() { return value.getNumDeletedRecords(); }
    public OptionalLong getNumDeletionVectors() { return value.getNumDeletionVectors(); }
    public Optional<DeletedRecordCountsHistogram> getDeletedRecordCountsHistogram() {
        return value.getDeletedRecordCountsHistogram().map(DeletedRecordCountsHistogram::new);
    }

    /** Builder for CRC state. */
    public static final class Builder {
        private final io.delta.unified_kernel.snapshot.Crc.Builder value;

        private Builder(long version) {
            value = io.delta.unified_kernel.snapshot.Crc.builder(version);
        }

        public Builder withMetadata(Metadata metadata) {
            value.withMetadata(metadata.toKernel());
            return this;
        }

        public Builder withProtocol(Protocol protocol) {
            value.withProtocol(protocol.toKernel());
            return this;
        }

        public Builder withFileStats(FileStatsState input) {
            value.withFileStats(input.value);
            return this;
        }

        public Builder withInCommitTimestamp(OptionalLong input) {
            value.withInCommitTimestamp(input);
            return this;
        }

        public Builder withSetTransactions(SetTransactionState input) {
            value.withSetTransactions(input.value);
            return this;
        }

        public Builder withDomainMetadata(DomainMetadataState input) {
            value.withDomainMetadata(input.value);
            return this;
        }

        /**
         * Sets live files at the CRC version; {@code Optional.empty()} means not cached.
         * Uses Unified Kernel's Add record directly to avoid wrapping every cached file.
         */
        public Builder withUnifiedAllFiles(Optional<List<Add>> input) {
            value.withAllFiles(input);
            return this;
        }

        public Builder withTransactionId(Optional<String> input) {
            value.withTransactionId(input);
            return this;
        }

        public Builder withNumDeletedRecords(OptionalLong input) {
            value.withNumDeletedRecords(input);
            return this;
        }

        public Builder withNumDeletionVectors(OptionalLong input) {
            value.withNumDeletionVectors(input);
            return this;
        }

        public Builder withDeletedRecordCountsHistogram(
                Optional<DeletedRecordCountsHistogram> input) {
            value.withDeletedRecordCountsHistogram(input.map(histogram -> histogram.value));
            return this;
        }

        public Crc build() { return new Crc(value.build()); }
    }
}
