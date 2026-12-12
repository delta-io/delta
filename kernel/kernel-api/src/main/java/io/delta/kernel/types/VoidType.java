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
package io.delta.kernel.types;

import io.delta.kernel.annotation.Evolving;

/**
 * A type whose values are always {@code null}. Columns of this type are never stored in data files:
 * writers omit them and readers reconstruct them as all-null columns.
 *
 * <p>Kernel reads VOID columns as all-null columns. Kernel does not write data files to a table
 * whose schema, as set by the transaction, contains a VOID type. It throws a {@link
 * io.delta.kernel.exceptions.KernelException} for:
 *
 * <ul>
 *   <li>building a transaction with a schema that contains a VOID type: the schema of a created or
 *       replaced table, or a schema set with {@code TransactionBuilder.withSchema} or {@code
 *       UpdateTableTransactionBuilder.withUpdatedSchema}, e.g. one that adds a column and keeps the
 *       VOID columns;
 *   <li>changing the type of an existing VOID column by schema evolution, e.g. from VOID to INT;
 *   <li>{@link io.delta.kernel.Transaction#transformLogicalData} and both {@code
 *       Transaction.getWriteContext} overloads, if the transaction's schema contains a VOID type;
 *   <li>{@link io.delta.kernel.Transaction#commit} with any {@code add} action, including one with
 *       {@code dataChange = false}, if the transaction's schema contains a VOID type.
 * </ul>
 *
 * <p>So commits that keep the VOID columns of a table cannot add data files, e.g. they can only
 * change table properties (including enabling column mapping) or remove files. Replacing the table
 * with a schema without VOID types, e.g. one where a VOID column becomes INT, or dropping all VOID
 * columns can add data files.
 *
 * <p>See the <a href="https://github.com/delta-io/delta/blob/master/PROTOCOL.md#void-type">Void
 * Type</a> section of the Delta protocol.
 *
 * @since 4.5.0
 */
@Evolving
public class VoidType extends BasePrimitiveType {
  public static final VoidType VOID = new VoidType();

  private VoidType() {
    super("void");
  }
}
