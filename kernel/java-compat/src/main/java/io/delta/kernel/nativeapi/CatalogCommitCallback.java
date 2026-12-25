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

package io.delta.kernel.nativeapi;

/**
 * Catalog commit callback invoked during {@code Transaction.commit} to ratify the staged
 * commit in the catalog.
 *
 * <p>May be invoked on a background thread, so implementations must be thread-safe.
 *
 * <p>Signal failure by returning a non-null error message or by throwing. Either aborts the
 * commit, and a thrown exception is surfaced as the commit error.
 */
@FunctionalInterface
public interface CatalogCommitCallback {

    /**
     * @return {@code null} on success, or a non-null error message to abort the commit
     */
    String commit(CatalogCommitRequest request);
}
