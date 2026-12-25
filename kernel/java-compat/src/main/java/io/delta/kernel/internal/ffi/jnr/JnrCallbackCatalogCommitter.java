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

import io.delta.kernel.nativeapi.CatalogCommitCallback;
import io.delta.kernel.nativeapi.CatalogCommitRequest;
import io.delta.unified_kernel.internal.ffi.OwnedHandle;
import io.delta.kernel.commit.Committer;
import java.util.Objects;
import jnr.ffi.Pointer;

/** Adds Java catalog routing context to native commit requests. */
public final class JnrCallbackCatalogCommitter implements Committer {
    private final io.delta.unified_kernel.internal.ffi.CatalogCommitterCallback delegate;

    public JnrCallbackCatalogCommitter(String tableId, String catalog, String schema,
            String tableName, String tableUri, CatalogCommitCallback callback) {
        Objects.requireNonNull(tableUri, "tableUri");
        Objects.requireNonNull(callback, "callback");
        delegate = new io.delta.unified_kernel.internal.ffi.CatalogCommitterCallback(
                tableId, catalog, schema, tableName, request ->
                        callback.commit(new CatalogCommitRequest(
                                request.tableId(), tableUri, catalog, schema, tableName,
                                request.stagedCommit().map(commit ->
                                        new CatalogCommitRequest.StagedCommit(
                                                commit.version(), commit.timestamp(),
                                                commit.fileName(), commit.fileSize(),
                                                commit.fileModificationTimestamp())),
                                request.latestBackfilledVersion())));
    }

    io.delta.unified_kernel.commit.Committer newCommitter() {
        return delegate.newCommitter();
    }

    OwnedHandle<Pointer> newCommitterHandle() {
        return delegate.newCommitterHandle();
    }
}
