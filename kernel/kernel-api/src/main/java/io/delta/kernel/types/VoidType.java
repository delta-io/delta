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
 * <p>Kernel reads VOID columns as all-null columns. Creating tables with VOID columns and writing
 * data files to tables with VOID columns are not supported yet: the data write APIs of {@link
 * io.delta.kernel.Transaction} throw a {@link io.delta.kernel.exceptions.KernelException}. Commits
 * without data files, such as metadata-only commits, are allowed.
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
