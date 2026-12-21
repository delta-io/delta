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
import io.delta.kernel.engine.Engine;
import io.delta.kernel.types.StructType;

import java.util.List;
import java.util.Map;

/**
 * Drop-in wrapper interface for {@code io.delta.kernel.transaction.TransactionBuilder} -- the
 * fluent transaction-builder used by {@code Table.createTransactionBuilder}.
 *
 * <p>Invoked on the CREATE TABLE path. All methods are declared for source compatibility;
 * the CREATE TABLE path is implemented and writer / DDL methods throw.
 * TODO: Wire writer / DDL paths.
 */
public interface TransactionBuilder {

    TransactionBuilder withSchema(Engine engine, StructType schema);

    TransactionBuilder withPartitionColumns(Engine engine, List<String> partitionColumns);

    TransactionBuilder withTableProperties(Engine engine, Map<String, String> properties);

    Transaction build(Engine engine);
}
