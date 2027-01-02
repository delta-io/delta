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

package io.delta.kernel;

/**
 * Drop-in wrapper for {@code io.delta.kernel.PartitionKeyType}.
 *
 * <p>Indicates whether the partition-column keys of a {@code partitionValues} map passed to
 * {@link Transaction#getWriteContext(io.delta.kernel.engine.Engine, io.delta.kernel.data.Row,
 * java.util.Map, PartitionKeyType)} are logical or physical (column-mapping) column names.
 */
public enum PartitionKeyType {
    LOGICAL,

    PHYSICAL;

    /** @return the shaded kernel {@code PartitionKeyType} matching this wrapper value by name. */
    public kerneljvm.io.delta.kernel.PartitionKeyType unwrap() {
        return kerneljvm.io.delta.kernel.PartitionKeyType.valueOf(name());
    }

    /** @return the wrapper {@code PartitionKeyType} matching the given shaded value by name. */
    public static PartitionKeyType wrap(kerneljvm.io.delta.kernel.PartitionKeyType delegate) {
        return delegate == null ? null : PartitionKeyType.valueOf(delegate.name());
    }
}
