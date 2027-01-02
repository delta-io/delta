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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.List;
import java.util.Map;

import jnr.ffi.Runtime;
import jnr.ffi.Struct;
import org.junit.jupiter.api.Test;

import io.delta.unified_kernel.exceptions.KernelError;
import io.delta.unified_kernel.exceptions.RustKernelException;
import io.delta.unified_kernel.internal.ffi.KernelErrors;
import io.delta.unified_kernel.internal.ffi.bindings.FfiScope;
import io.delta.unified_kernel.internal.ffi.bindings.DeltaErrorInfo;
import io.delta.unified_kernel.internal.ffi.bindings.ErrorAllocators;
import io.delta.unified_kernel.internal.ffi.bindings.KernelErrorInfo;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultArrowFFIData;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultArrowResultPtr;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultBool;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultFfiCommitAt;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultFfiLogSegmentStats;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleExclusiveCommittedTransaction;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleExclusiveCreateTableTransactionBuilder;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleExclusiveCreateTableTransaction;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleExclusiveDvDescriptor;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleExclusiveEngineData;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleExclusiveFileReadResultIterator;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleExclusiveRustString;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleExclusiveScanBuilder;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleExclusiveUpdateTableTransaction;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleExclusiveUpdateTableTransactionBuilder;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleMutableCommitter;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleMutableFfiCommitRangeBuilder;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleMutableFfiEngineBuilder;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleMutableFfiSnapshotBuilder;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleSharedCommitActionsIterator;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleSharedCommitFilesIterator;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleSharedCommitRange;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleSharedExternEngine;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleSharedScan;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleSharedScanMetadataIterator;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleSharedSnapshot;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultNullableCvoid;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultUsize;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultVersion;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResulti64;
import io.delta.unified_kernel.internal.ffi.bindings.FfiCommitFile;
import io.delta.unified_kernel.internal.ffi.bindings.FfiPublicationWatermark;
import io.delta.unified_kernel.internal.ffi.bindings.FfiSnapshotHint;
import io.delta.unified_kernel.internal.ffi.bindings.FfiCheckpointInfo;
import io.delta.unified_kernel.internal.ffi.bindings.ScanPlanResult;
import io.delta.unified_kernel.internal.ffi.bindings.KernelStringSlice;
import io.delta.unified_kernel.internal.ffi.bindings.OptionalValueFfiFileStats;
import io.delta.unified_kernel.internal.ffi.bindings.OptionalValueHandleSharedSnapshot;
import io.delta.unified_kernel.internal.ffi.bindings.OptionalValueHandleSharedTableState;
import io.delta.unified_kernel.internal.ffi.bindings.OptionalValuebool;

class JnrAbiLayoutTest {

    private static final Runtime RUNTIME = Runtime.getSystemRuntime();
    private static final Method MEMBER_OFFSET = memberOffsetMethod();

    private static final List<Class<? extends Struct>> FLAT_EXTERN_RESULTS = List.of(
        ExternResultArrowFFIData.class,
        ExternResultArrowResultPtr.class,
        ExternResultBool.class,
        ExternResultHandleExclusiveCommittedTransaction.class,
        ExternResultHandleExclusiveCreateTableTransactionBuilder.class,
        ExternResultHandleExclusiveCreateTableTransaction.class,
        ExternResultHandleExclusiveDvDescriptor.class,
        ExternResultHandleExclusiveEngineData.class,
        ExternResultHandleExclusiveFileReadResultIterator.class,
        ExternResultHandleExclusiveRustString.class,
        ExternResultHandleExclusiveScanBuilder.class,
        ExternResultHandleExclusiveUpdateTableTransaction.class,
        ExternResultHandleExclusiveUpdateTableTransactionBuilder.class,
        ExternResultHandleMutableCommitter.class,
        ExternResultHandleMutableFfiCommitRangeBuilder.class,
        ExternResultHandleMutableFfiEngineBuilder.class,
        ExternResultHandleMutableFfiSnapshotBuilder.class,
        ExternResultHandleSharedCommitActionsIterator.class,
        ExternResultHandleSharedCommitFilesIterator.class,
        ExternResultHandleSharedCommitRange.class,
        ExternResultHandleSharedExternEngine.class,
        ExternResultHandleSharedScan.class,
        ExternResultHandleSharedScanMetadataIterator.class,
        ExternResultHandleSharedSnapshot.class,
        ExternResultNullableCvoid.class,
        ExternResultUsize.class,
        ExternResultVersion.class,
        ExternResulti64.class);

    @Test
    void flatExternResultsMatchTheCAbi() throws ReflectiveOperationException {
        for (Class<? extends Struct> type : FLAT_EXTERN_RESULTS) {
            assertLayout(type, 16, 8, Map.of("tag", 0, "body", 8));
        }
    }

    @Test
    void compositeStructsMatchTheCAbi() throws ReflectiveOperationException {
        assertLayout(ErrorAllocators.class, 24, 8,
            Map.of("context", 0, "allocate_kernel_error", 8, "allocate_delta_error", 16));
        assertLayout(KernelErrorInfo.class, 40, 8,
            Map.of("code", 0, "message.ptr", 8, "sources.ptr", 24, "sources.len", 32));
        assertLayout(DeltaErrorInfo.class, 112, 8,
            Map.of("condition.ptr", 0, "sql_state.tag", 16,
                "parameters.ptr", 40, "message.ptr", 56,
                "backtrace.tag", 72, "backtrace.some.ptr", 80,
                "sources.ptr", 96, "sources.len", 104));
        assertLayout(OptionalValueHandleSharedSnapshot.class, 16, 8, Map.of("tag", 0, "some", 8));
        assertEquals(0, OptionalValueHandleSharedSnapshot.TAG_SOME);
        assertEquals(1, OptionalValueHandleSharedSnapshot.TAG_NONE);
        // kernel_abi_checks.c: ASSERT_OPTIONAL_VALUE(OptionalValueHandleSharedTableState, ..., 16)
        // and ASSERT_LAYOUT(OptionalValuebool, 8, 4) with some at 4.
        assertLayout(
            OptionalValueHandleSharedTableState.class, 16, 8, Map.of("tag", 0, "some", 8));
        assertLayout(OptionalValuebool.class, 8, 4, Map.of("tag", 0, "some", 4));
        assertLayout(ExternResultFfiLogSegmentStats.class, 24, 8,
            Map.of("tag", 0, "numCommitFiles", 8, "totalCommitFileBytes", 16));
        assertLayout(KernelStringSlice.class, 16, 8, Map.of("ptr", 0, "len", 8));
        assertLayout(FfiPublicationWatermark.class, 16, 8,
            Map.of("tag", 0, "published_through", 8));
        assertLayout(FfiCheckpointInfo.class, 192, 8,
            Map.of("checkpoint_type", 0, "leaf_schema.ptr", 8, "leaf_file_count", 24,
                "size_in_bytes", 32, "last_checkpoint.version", 40, "kind", 184));
        assertLayout(FfiSnapshotHint.class, 288, 8,
            Map.of("version", 0, "freshness", 8, "last_checkpoint", 248, "crc", 256,
                "checkpoint_type.tag", 280));
        assertLayout(
            ExternResultFfiCommitAt.class,
            24,
            8,
            Map.of("tag", 0, "version", 8, "timestamp", 16));
        assertLayout(
            OptionalValueFfiFileStats.class,
            24,
            8,
            Map.of("tag", 0, "numFiles", 8, "tableSizeBytes", 16));
        assertLayout(
            ScanPlanResult.class,
            24,
            8,
            Map.of("resultTag", 0, "optionalTag", 4, "ptr", 8, "len", 16));
    }

    @Test
    void logSegmentStatsPreserveUnsignedBitsAndAliasTheErrorPointer() {
        var result = new ExternResultFfiLogSegmentStats(RUNTIME);
        result.numCommitFiles.set(Long.MIN_VALUE);
        result.totalCommitFileBytes.set(-1L);
        assertEquals(Long.MIN_VALUE, result.value().numCommitFiles());
        assertEquals(-1L, result.value().totalCommitFileBytes());
        result.tag.set(1);
        result.numCommitFiles.set(0x1234L);
        assertEquals(0x1234L, result.errorAddress());
    }

    @Test
    void logSegmentStatsDecodeNativeErrorsWithoutReadingSuccessFields() {
        try (FfiScope scope = FfiScope.confined()) {
            var errorBody = scope.alloc(Integer.BYTES);
            errorBody.putInt(0, KernelError.GenericError.discriminant());
            var result = new ExternResultFfiLogSegmentStats(RUNTIME);
            result.tag.set(1);
            result.numCommitFiles.set(errorBody.pointer().address());
            var error = assertThrows(RustKernelException.class,
                    () -> KernelErrors.unwrap("snapshot_log_segment_stats", result));
            assertEquals(KernelError.GenericError, error.kind());
            assertEquals("snapshot_log_segment_stats", error.op());
        }
    }

    @Test
    void publicationWatermarkHasTheExpectedNestedOffset() {
        FfiSnapshotHint hint = new FfiSnapshotHint(RUNTIME);
        hint.publication_watermark.tag.set(2);
        hint.publication_watermark.published_through.set(8L);
        assertEquals(2, Struct.getMemory(hint).getInt(264));
        assertEquals(8L, Struct.getMemory(hint).getLongLong(272));
        hint.checkpoint_type.tag.set(0);
        hint.checkpoint_type.some.set(2);
        assertEquals(0, Struct.getMemory(hint).getInt(280));
        assertEquals(2, Struct.getMemory(hint).getInt(284));
    }

    @Test
    void commitFileMatchesTheCAbi() throws ReflectiveOperationException {
        FfiCommitFile value = new FfiCommitFile(RUNTIME);

        assertEquals(40, Struct.size(value));
        assertEquals(8, Struct.alignment(value));
        assertEquals(0, memberOffset(value.version));
        assertEquals(8, memberOffset(value.file.location.ptr));
        assertEquals(16, memberOffset(value.file.location.len));
        assertEquals(24, memberOffset(value.file.last_modified));
        assertEquals(32, memberOffset(value.file.size));
    }

    private static void assertLayout(
            Class<? extends Struct> type,
            int expectedSize,
            int expectedAlignment,
            Map<String, Integer> expectedOffsets) throws ReflectiveOperationException {
        Struct value = type.getConstructor(Runtime.class).newInstance(RUNTIME);
        assertEquals(expectedSize, Struct.size(value), type.getSimpleName() + " size");
        assertEquals(expectedAlignment, Struct.alignment(value),
            type.getSimpleName() + " alignment");
        for (Map.Entry<String, Integer> entry : expectedOffsets.entrySet()) {
            Object member = value;
            for (String name : entry.getKey().split("\\.")) {
                Field field = member.getClass().getField(name);
                field.setAccessible(true);
                member = field.get(member);
            }
            assertEquals(entry.getValue().longValue(), memberOffset(member),
                type.getSimpleName() + "." + entry.getKey() + " offset");
        }
    }

    private static long memberOffset(Object member) throws ReflectiveOperationException {
        return (long) MEMBER_OFFSET.invoke(member);
    }

    private static Method memberOffsetMethod() {
        try {
            Method method = Class.forName("jnr.ffi.Struct$Member").getDeclaredMethod("offset");
            method.setAccessible(true);
            return method;
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }
}
