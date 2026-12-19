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

package io.delta.kernel.transaction;

import io.delta.kernel.Transaction;
import io.delta.kernel.commit.Committer;
import io.delta.kernel.engine.Engine;

import java.util.Map;

/**
 * Drop-in wrapper interface for {@code io.delta.kernel.transaction.CreateTableTransactionBuilder}.
 *
 * <p>Implementations are backend-specific: the native backend uses
 * {@code io.delta.kernel.internal.ffi.jnr.transaction.CreateTableTransactionBuilderImpl}; the JVM uses
 * {@code io.delta.kernel.internal.jvm.JvmCreateTableTransactionBuilder}. Both are dispatched via
 * {@link io.delta.kernel.TableManager#buildCreateTableTransaction}.
 *
 * <p>Unpartitioned, partitioned, and clustered CREATE TABLE work on both backends, including
 * clustering with an empty column list. Clustering columns can refer to nested fields. The native
 * kernel requires at least one non-partition column at build; the JVM backend does not.
 */
public interface CreateTableTransactionBuilder {

    CreateTableTransactionBuilder withTableProperties(Map<String, String> properties);

    CreateTableTransactionBuilder withDataLayoutSpec(DataLayoutSpec dataLayoutSpec);

    CreateTableTransactionBuilder withCommitter(Committer committer);

    Transaction build(Engine engine);
}
