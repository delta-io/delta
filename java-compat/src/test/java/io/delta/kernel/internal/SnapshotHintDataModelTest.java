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

package io.delta.kernel.internal;

import io.delta.kernel.PublicationWatermark;
import io.delta.kernel.SnapshotHint;
import io.delta.kernel.internal.actions.DomainMetadata;
import io.delta.kernel.internal.actions.Format;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.actions.SetTransaction;
import io.delta.kernel.internal.checkpoints.CheckpointMetadata;
import io.delta.kernel.internal.checkpoints.CheckpointNonFileAction;
import io.delta.kernel.internal.checkpoints.CheckpointInfo;
import io.delta.kernel.internal.checkpoints.LastCheckpointHint;
import io.delta.kernel.internal.checkpoints.LastCheckpointV2;
import io.delta.kernel.internal.checkpoints.Sidecar;
import io.delta.kernel.internal.checksum.Crc;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.FileStatus;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SnapshotHintDataModelTest {
    @Test
    void metadataRejectsNullMapEntriesInsteadOfDroppingThem() {
        Map<String, String> invalid = new HashMap<>();
        invalid.put("key", null);
        for (boolean inFormat : new boolean[] {false, true}) {
            NullPointerException error = assertThrows(NullPointerException.class,
                () -> new Metadata("id", Optional.empty(), Optional.empty(),
                    new Format("parquet", inFormat ? invalid : Map.of()),
                    "{}", new StructType(), List.of(), Optional.empty(),
                    inFormat ? Map.of() : invalid));
            assertTrue(error.getMessage().contains(
                inFormat ? "formatOptions" : "configuration"), error.getMessage());
        }
    }

    @Test
    void transactionRejectsMissingRequiredValues() {
        assertEquals(Optional.empty(),
            new SetTransaction("app", 0L, Optional.empty()).getLastUpdated());
        assertEquals("appId", assertThrows(NullPointerException.class,
            () -> new SetTransaction(null, 0L, Optional.empty())).getMessage());
        assertThrows(NullPointerException.class,
            () -> new SetTransaction("app", null, Optional.empty()));
        assertEquals("lastUpdated", assertThrows(NullPointerException.class,
            () -> new SetTransaction("app", 0L, null)).getMessage());
    }

    @Test
    void snapshotHintRejectsNegativeVersions() {
        IllegalArgumentException negative =
            assertThrows(IllegalArgumentException.class, () -> snapshotHint(-1L));
        assertTrue(negative.getMessage().contains("-1"));
        IllegalArgumentException minValue =
            assertThrows(IllegalArgumentException.class, () -> snapshotHint(Long.MIN_VALUE));
        assertTrue(minValue.getMessage().contains(Long.toString(Long.MIN_VALUE)));
        assertEquals(0L, snapshotHint(0L).getVersion());
    }

    @Test
    void hintSizingDelegatesToUnifiedKernel() {
        SnapshotHint hint = snapshotHint(0L);
        assertEquals(hint.toKernel().estimateNativeMemory(), hint.estimateNativeMemory());
        assertTrue(hint.estimateNativeMemory() > 0);
    }

    @Test
    void snapshotHintCopiesPathsAndDistinguishesInferredFromExplicitWatermark() {
        List<FileStatus> paths = new ArrayList<>(
            List.of(FileStatus.of("file:///table/_delta_log/00000000000000000000.json", 1, 2)));
        SnapshotHint inferred = new SnapshotHint(0, false, paths, new Protocol(1, 2),
            metadata(), Optional.empty(), Optional.empty());
        SnapshotHint explicitNone = new SnapshotHint(0, false, paths, new Protocol(1, 2),
            metadata(), Optional.empty(), Optional.empty(),
            PublicationWatermark.noPublishedCommits());
        paths.clear();
        assertEquals(1, inferred.getLogFiles().size());
        assertEquals(1, explicitNone.getLogFiles().size());
        assertThrows(UnsupportedOperationException.class, () -> inferred.getLogFiles().clear());
        assertEquals(PublicationWatermark.inferFromLogPaths(), inferred.getPublicationWatermark());
        assertEquals(PublicationWatermark.noPublishedCommits(),
            explicitNone.getPublicationWatermark());
        assertThrows(NullPointerException.class, () -> new SnapshotHint(
            0, false, List.of(), new Protocol(1, 2), metadata(), Optional.empty(),
            Optional.empty(), null));
    }

    @Test
    void publicationWatermarkHasExactlyThreeValidStates() {
        PublicationWatermark inferred = PublicationWatermark.inferFromLogPaths();
        PublicationWatermark none = PublicationWatermark.noPublishedCommits();
        PublicationWatermark through = PublicationWatermark.publishedThrough(0);
        assertEquals(PublicationWatermark.Kind.INFER_FROM_LOG_PATHS, inferred.getKind());
        assertEquals(PublicationWatermark.Kind.NO_PUBLISHED_COMMITS, none.getKind());
        assertEquals(PublicationWatermark.Kind.PUBLISHED_THROUGH, through.getKind());
        assertEquals(OptionalLong.empty(), inferred.getVersion());
        assertEquals(OptionalLong.empty(), none.getVersion());
        assertEquals(OptionalLong.of(0), through.getVersion());
        assertFalse(inferred.equals(none));
        assertFalse(through.equals(none));
        assertFalse(through.equals(null));
        assertEquals(through, PublicationWatermark.publishedThrough(0));
        assertEquals(through.hashCode(), PublicationWatermark.publishedThrough(0).hashCode());
        assertEquals(OptionalLong.of(Long.MAX_VALUE),
            PublicationWatermark.publishedThrough(Long.MAX_VALUE).getVersion());
        assertThrows(IllegalArgumentException.class,
            () -> PublicationWatermark.publishedThrough(-1));
        assertThrows(IllegalArgumentException.class,
            () -> PublicationWatermark.publishedThrough(Long.MIN_VALUE));
    }

    @Test
    void checkpointModelsDefensivelyCopyCollections() {
        Map<String, String> tags = new HashMap<>();
        tags.put("key", "value");
        Sidecar sidecar = new Sidecar("sidecar.parquet", 10L, 20L, Optional.of(tags));
        CheckpointMetadata checkpointMetadata =
            new CheckpointMetadata(7L, Optional.of(tags));

        List<Sidecar> sidecars = new ArrayList<>(Collections.singletonList(sidecar));
        List<CheckpointNonFileAction> actions = new ArrayList<>(Collections.singletonList(
            CheckpointNonFileAction.checkpointMetadata(checkpointMetadata)));
        LastCheckpointV2 v2 = new LastCheckpointV2(
            "checkpoint.parquet",
            OptionalLong.of(30L),
            OptionalLong.of(40L),
            Optional.of(sidecars),
            Optional.of(actions));
        LastCheckpointHint checkpoint = new LastCheckpointHint(
            7L,
            1L,
            OptionalLong.empty(),
            OptionalLong.of(30L),
            OptionalLong.empty(),
            Optional.empty(),
            Optional.empty(),
            Optional.of(tags),
            Optional.of(v2));

        tags.put("later", "mutation");
        sidecars.clear();
        actions.clear();

        Map<String, String> expectedTags = Collections.singletonMap("key", "value");
        assertEquals(expectedTags, sidecar.getTags().get());
        assertEquals(expectedTags, checkpointMetadata.getTags().get());
        assertEquals(expectedTags, checkpoint.getTags().get());
        assertEquals(List.of(sidecar.toKernel()), v2.getSidecars().orElseThrow().stream()
            .map(Sidecar::toKernel).toList());
        assertEquals(1, v2.getNonFileActions().get().size());
        assertThrows(
            UnsupportedOperationException.class,
            () -> v2.getSidecars().get().clear());
        assertThrows(
            UnsupportedOperationException.class,
            () -> checkpoint.getTags().get().clear());
    }

    @Test
    void checkpointModelsPreserveAbsentAndPresentEmptyCollections() {
        LastCheckpointV2 absent = new LastCheckpointV2(
            "checkpoint.parquet",
            OptionalLong.empty(),
            OptionalLong.empty(),
            Optional.empty(),
            Optional.empty());
        LastCheckpointV2 presentEmpty = new LastCheckpointV2(
            "checkpoint.parquet",
            OptionalLong.empty(),
            OptionalLong.empty(),
            Optional.of(Collections.emptyList()),
            Optional.of(Collections.emptyList()));

        assertFalse(absent.getSidecars().isPresent());
        assertFalse(absent.getNonFileActions().isPresent());
        assertTrue(presentEmpty.getSidecars().isPresent());
        assertTrue(presentEmpty.getSidecars().get().isEmpty());
        assertTrue(presentEmpty.getNonFileActions().isPresent());
        assertTrue(presentEmpty.getNonFileActions().get().isEmpty());
    }

    @Test
    void checkpointInfoKeepsLeafFilesWhenBoundedHintListsAreAbsent() {
        // Given: a manifest checkpoint whose bounded hint omits its schema and file lists.
        LastCheckpointHint hint = new LastCheckpointHint(7, -1, OptionalLong.empty(),
            OptionalLong.of(120), OptionalLong.empty(), Optional.empty(), Optional.empty(),
            Optional.empty(), Optional.empty());
        String leafSchema = new StructType()
            .add("add", new StructType().add("path", StringType.STRING)).toJson();

        // When: the copied value is wrapped in the compatibility model.
        CheckpointInfo info = CheckpointInfo.fromKernel(
            new io.delta.unified_kernel.snapshot.CheckpointInfo(
                leafSchema, 11, 120, hint.toKernel(),
                io.delta.unified_kernel.snapshot.CheckpointKind.MANIFEST));

        // Then: the leaf schema and count come from the info, not from the bounded hint.
        assertEquals(7, info.getVersion());
        assertEquals(leafSchema, info.getLeafSchema());
        assertEquals(11, info.getLeafFileCount());
    }

    @Test
    void crcModelsDefensivelyCopyCollectionsAndArrays() {
        List<SetTransaction> transactions = new ArrayList<>(Collections.singletonList(
            new SetTransaction("app", 3L, Optional.empty())));
        List<DomainMetadata> domains = new ArrayList<>(Collections.singletonList(
            new DomainMetadata("domain", "configuration", false)));
        long[] counts = {1L, 2L, 3L};
        Crc.DeletedRecordCountsHistogram histogram =
            new Crc.DeletedRecordCountsHistogram(counts);
        Crc crc = Crc.builder(7L)
            .withMetadata(metadata())
            .withProtocol(new Protocol(1, 2))
            .withFileStats(Crc.FileStatsState.indeterminate())
            .withSetTransactions(new Crc.SetTransactionState(
                Crc.CollectionStateKind.COMPLETE, transactions))
            .withDomainMetadata(new Crc.DomainMetadataState(
                Crc.CollectionStateKind.COMPLETE, domains))
            .withDeletedRecordCountsHistogram(Optional.of(histogram))
            .build();

        transactions.clear();
        domains.clear();
        counts[0] = 99L;
        assertEquals(1, crc.getSetTransactionState().getTransactions().size());
        assertEquals(1, crc.getDomainMetadataState().getDomainMetadata().size());
        assertArrayEquals(new long[] {1L, 2L, 3L}, histogram.getDeletedRecordCounts());
        long[] returnedCounts = histogram.getDeletedRecordCounts();
        returnedCounts[1] = 99L;
        assertArrayEquals(new long[] {1L, 2L, 3L}, histogram.getDeletedRecordCounts());
        assertThrows(
            UnsupportedOperationException.class,
            () -> crc.getSetTransactionState().getTransactions().clear());
        assertThrows(
            UnsupportedOperationException.class,
            () -> crc.getDomainMetadataState().getDomainMetadata().clear());
    }

    @Test
    void compatibilityHintRetainsUnifiedStateByIdentity() {
        SnapshotHint original = snapshotHint(7L);
        io.delta.unified_kernel.SnapshotHint value = original.toKernel();
        SnapshotHint wrapped = SnapshotHint.fromKernel(value);
        assertSame(value, wrapped.toKernel());
        assertSame(value.getMetadata(), wrapped.getMetadata().toKernel());
        assertSame(value.getProtocol(), wrapped.getProtocol().toKernel());
        assertEquals(original.getMetadata(), wrapped.getMetadata());
        assertSame(value.getPublicationWatermark(),
            wrapped.getPublicationWatermark().toKernel());
    }

    @Test
    void protocolViewsShareCanonicalValuesAndRemainSerializable() throws Exception {
        Protocol original = new Protocol(3, 7,
            new LinkedHashSet<>(List.of("v2Checkpoint", "columnMapping")),
            new LinkedHashSet<>(List.of("domainMetadata", "columnMapping")));
        var value = original.toKernel();
        Protocol wrapped = Protocol.fromKernel(value);
        assertSame(value, wrapped.toKernel());
        assertSame(value.readerFeatures(), wrapped.getReaderFeatures());
        assertSame(value.writerFeatures(), wrapped.getWriterFeatures());
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream stream = new ObjectOutputStream(bytes)) {
            stream.writeObject(wrapped);
        }
        try (ObjectInputStream stream = new ObjectInputStream(
                new ByteArrayInputStream(bytes.toByteArray()))) {
            Protocol restored = (Protocol) stream.readObject();
            assertEquals(wrapped, restored);
            assertEquals(new ArrayList<>(wrapped.getReaderFeatures()),
                new ArrayList<>(restored.getReaderFeatures()));
            assertEquals(new ArrayList<>(wrapped.getWriterFeatures()),
                new ArrayList<>(restored.getWriterFeatures()));
            assertEquals(wrapped.supportsReaderFeatures(), restored.supportsReaderFeatures());
            assertEquals(wrapped.supportsWriterFeatures(), restored.supportsWriterFeatures());
            assertThrows(UnsupportedOperationException.class,
                () -> restored.getReaderFeatures().clear());
            assertThrows(UnsupportedOperationException.class,
                () -> restored.getWriterFeatures().clear());
        }
    }

    @Test
    void checkpointViewsShareValuesAndNestedCollections() {
        Sidecar sidecar = new Sidecar("sidecar.parquet", 10, 20, Optional.of(Map.of("k", "v")));
        CheckpointMetadata metadata = new CheckpointMetadata(7, Optional.of(Map.of("k", "v")));
        CheckpointNonFileAction action = CheckpointNonFileAction.checkpointMetadata(metadata);
        LastCheckpointV2 v2 = new LastCheckpointV2("checkpoint.parquet",
            OptionalLong.empty(), OptionalLong.empty(),
            Optional.of(List.of(sidecar)), Optional.of(List.of(action)));
        LastCheckpointHint hint = new LastCheckpointHint(7, 1,
            OptionalLong.empty(), OptionalLong.empty(), OptionalLong.empty(),
            Optional.empty(), Optional.empty(), Optional.empty(), Optional.of(v2));
        LastCheckpointHint wrapped = LastCheckpointHint.fromKernel(hint.toKernel());
        assertSame(hint.toKernel(), wrapped.toKernel());
        assertSame(v2.toKernel(), wrapped.getV2Checkpoint().orElseThrow().toKernel());
        assertSame(sidecar.toKernel(),
            wrapped.getV2Checkpoint().orElseThrow().getSidecars().orElseThrow()
                .get(0).toKernel());
        assertSame(action.toKernel(),
            wrapped.getV2Checkpoint().orElseThrow().getNonFileActions().orElseThrow()
                .get(0).toKernel());
        assertSame(metadata.toKernel(),
            CheckpointMetadata.fromKernel(metadata.toKernel()).toKernel());
        assertSame(sidecar.getTags().orElseThrow(),
            Sidecar.fromKernel(sidecar.toKernel()).getTags().orElseThrow());
    }

    @Test
    void crcViewPreservesFullAddActions() {
        io.delta.unified_kernel.snapshot.Add add = new io.delta.unified_kernel.snapshot.Add(
            "part.parquet", Map.of(), 10, 20, true, Optional.empty(),
            Optional.of(Map.of("nullable", Optional.empty())), Optional.empty(),
            OptionalLong.of(3), OptionalLong.of(7), Optional.of("provider"));
        io.delta.unified_kernel.snapshot.Crc value = io.delta.unified_kernel.snapshot.Crc.builder(7)
            .withMetadata(metadata().toKernel())
            .withProtocol(new Protocol(1, 2).toKernel())
            .withFileStats(io.delta.unified_kernel.snapshot.Crc.FileStatsState.indeterminate())
            .withSetTransactions(new io.delta.unified_kernel.snapshot.Crc.SetTransactionState(
                io.delta.unified_kernel.snapshot.Crc.CollectionStateKind.COMPLETE, List.of()))
            .withDomainMetadata(new io.delta.unified_kernel.snapshot.Crc.DomainMetadataState(
                io.delta.unified_kernel.snapshot.Crc.CollectionStateKind.COMPLETE, List.of()))
            .withAllFiles(Optional.of(List.of(add)))
            .build();
        Crc wrapped = Crc.fromKernel(value);
        assertSame(value, wrapped.toKernel());
        assertSame(add, wrapped.toKernel().getAllFiles().orElseThrow().get(0));
        Crc rebuilt = crcBuilder()
            .withUnifiedAllFiles(wrapped.toKernel().getAllFiles())
            .build();
        assertEquals(value.getAllFiles(), rebuilt.toKernel().getAllFiles());
        SnapshotHint hint = new SnapshotHint(7, false, List.of(), new Protocol(1, 2),
            metadata(), Optional.empty(), Optional.of(wrapped));
        assertSame(value, hint.toKernel().getCrc().orElseThrow());
        assertSame(value, SnapshotHint.fromKernel(hint.toKernel())
            .getCrc().orElseThrow().toKernel());
    }

    @Test
    void crcBuilderPreservesAbsentAndPresentEmptyFileLists() {
        Crc.Builder builder = crcBuilder();
        assertTrue(builder.build().toKernel().getAllFiles().isEmpty());
        assertTrue(builder.withUnifiedAllFiles(Optional.empty()).build()
            .toKernel().getAllFiles().isEmpty());
        Crc empty = builder.withUnifiedAllFiles(Optional.of(List.of())).build();
        assertEquals(Optional.of(List.of()), empty.toKernel().getAllFiles());
        assertEquals(empty.toKernel().getAllFiles(),
            Crc.fromKernel(empty.toKernel()).toKernel().getAllFiles());
    }

    @Test
    void crcBuilderCopiesFileListAndRejectsNullEntries() {
        List<io.delta.unified_kernel.snapshot.Add> files = new ArrayList<>();
        Crc.Builder builder = crcBuilder();
        Crc crc = builder.withUnifiedAllFiles(Optional.of(files)).build();
        files.add(null);
        assertTrue(crc.toKernel().getAllFiles().orElseThrow().isEmpty());
        assertThrows(NullPointerException.class,
            () -> builder.withUnifiedAllFiles(Optional.of(files)).build());
        assertThrows(NullPointerException.class, () -> builder.withUnifiedAllFiles(null));
    }

    @Test
    void metadataAndActionViewsReuseTheirUnderlyingValues() {
        Metadata metadata = metadata();
        Metadata wrapped = Metadata.fromKernel(metadata.toKernel());
        assertSame(metadata.toKernel(), wrapped.toKernel());
        assertSame(metadata.getSchemaString(), wrapped.getSchemaString());
        assertSame(metadata.getConfiguration(), wrapped.getConfiguration());
        SetTransaction transaction = new SetTransaction("app", 7L, Optional.empty());
        assertSame(transaction.toKernel(),
            SetTransaction.fromKernel(transaction.toKernel()).toKernel());
        DomainMetadata domain = new DomainMetadata("domain", "config", false);
        assertSame(domain.toKernel(), DomainMetadata.fromKernel(domain.toKernel()).toKernel());
    }

    @Test
    void compatibilityViewsRejectNullUnifiedState() {
        assertThrows(NullPointerException.class, () -> LastCheckpointHint.fromKernel(null));
        assertThrows(NullPointerException.class, () -> LastCheckpointV2.fromKernel(null));
        assertThrows(NullPointerException.class, () -> Sidecar.fromKernel(null));
        assertThrows(NullPointerException.class, () -> CheckpointMetadata.fromKernel(null));
        assertThrows(NullPointerException.class, () -> CheckpointNonFileAction.fromKernel(null));
        assertThrows(NullPointerException.class, () -> SnapshotHint.fromKernel(null));
        assertThrows(NullPointerException.class, () -> PublicationWatermark.fromKernel(null));
        assertThrows(NullPointerException.class, () -> Crc.fromKernel(null));
        assertThrows(NullPointerException.class, () -> Metadata.fromKernel(null));
    }

    private static Crc.Builder crcBuilder() {
        return Crc.builder(7)
            .withMetadata(metadata())
            .withProtocol(new Protocol(1, 2))
            .withFileStats(Crc.FileStatsState.indeterminate())
            .withSetTransactions(new Crc.SetTransactionState(
                Crc.CollectionStateKind.PARTIAL, List.of()))
            .withDomainMetadata(new Crc.DomainMetadataState(
                Crc.CollectionStateKind.PARTIAL, List.of()));
    }

    private static Metadata metadata() {
        String schemaString = "{\"type\":\"struct\",\"fields\":[]}";
        return new Metadata(
            "table-id",
            Optional.empty(),
            Optional.empty(),
            new Format(),
            schemaString,
            new StructType(),
            Collections.emptyList(),
            Optional.empty(),
            Collections.emptyMap());
    }

    private static SnapshotHint snapshotHint(long version) {
        return new SnapshotHint(
            version,
            false,
            Collections.emptyList(),
            new Protocol(1, 2),
            metadata(),
            Optional.empty(),
            Optional.empty());
    }
}
