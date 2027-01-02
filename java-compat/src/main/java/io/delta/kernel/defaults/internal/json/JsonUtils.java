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

package io.delta.kernel.defaults.internal.json;

import io.delta.kernel.data.Row;
import io.delta.kernel.internal.jvm.data.RowAdapter;
import io.delta.kernel.types.StructType;

/**
 * Drop-in wrapper for {@code io.delta.kernel.defaults.internal.json.JsonUtils}.
 *
 * <p>Callers invoke {@link #rowToJson(Row)} and {@link #rowFromJson(String, StructType)}; both
 * round-trip the {@link Row} and {@link StructType} arguments through wrap/unwrap so the
 * underlying serializer continues to operate on the shaded kernel types it was authored for.
 */
public final class JsonUtils {

    private JsonUtils() {}

    public static String rowToJson(Row row) {
        return kerneljvm.io.delta.kernel.defaults.internal.json.JsonUtils.rowToJson(
            RowAdapter.unwrap(row));
    }

    public static Row rowFromJson(String json, StructType schema) {
        return RowAdapter.wrap(
            kerneljvm.io.delta.kernel.defaults.internal.json.JsonUtils.rowFromJson(
                json, schema.toJavaKernelType()));
    }
}
