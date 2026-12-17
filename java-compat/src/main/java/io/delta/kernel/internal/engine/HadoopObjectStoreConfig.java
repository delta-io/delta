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

package io.delta.kernel.internal.engine;

import java.util.function.BiConsumer;
import org.apache.hadoop.conf.Configuration;

/** Compatibility error policy for the reusable Hadoop configuration helper. */
public final class HadoopObjectStoreConfig {
    private HadoopObjectStoreConfig() {}

    public static void forward(Configuration config, String path, BiConsumer<String, String> sink) {
        try {
            io.delta.unified_kernel.helpers.hadoop.HadoopObjectStoreConfig.forward(
                config, path, sink);
        } catch (io.delta.unified_kernel.exceptions.APIException error) {
            throw new io.delta.kernel.exceptions.APIException(error.getMessage(), error);
        }
    }
}
