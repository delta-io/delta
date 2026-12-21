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

package io.delta.kernel.engine;

import io.delta.kernel.data.ColumnarBatch;

/**
 * Drop-in wrapper for {@code io.delta.kernel.engine.FileReadResult}. Returned from
 * {@link ParquetHandler#readParquetFiles}. Carries the kerneljvm pair (data + filePath)
 * so callers that map {@code getData} over the iterator work unchanged.
 */
public final class FileReadResult {

    private final ColumnarBatch data;
    private final String filePath;

    public FileReadResult(ColumnarBatch data, String filePath) {
        this.data = data;
        this.filePath = filePath;
    }

    public ColumnarBatch getData() {
        return data;
    }

    public String getFilePath() {
        return filePath;
    }
}
