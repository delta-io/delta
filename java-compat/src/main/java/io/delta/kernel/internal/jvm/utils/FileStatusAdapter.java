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

package io.delta.kernel.internal.jvm.utils;

import io.delta.kernel.utils.FileStatus;

/**
 * Static helpers for bridging between wrapper {@link FileStatus} and the kerneljvm
 * equivalent. Kept in a separate class so the FQCNs match the {@code RowAdapter} /
 * {@code MapValueAdapter} / {@code ColumnVectorAdapter} pattern in the same package.
 */
public final class FileStatusAdapter {

    private FileStatusAdapter() {}

    public static FileStatus wrap(kerneljvm.io.delta.kernel.utils.FileStatus delegate) {
        return FileStatus.fromJavaKernel(delegate);
    }

    public static kerneljvm.io.delta.kernel.utils.FileStatus unwrap(FileStatus wrapper) {
        return wrapper == null ? null : wrapper.toJavaKernel();
    }
}
