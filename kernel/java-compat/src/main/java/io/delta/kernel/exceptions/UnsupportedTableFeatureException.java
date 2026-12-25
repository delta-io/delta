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

package io.delta.kernel.exceptions;

import java.util.Set;

/**
 * Drop-in wrapper for {@code io.delta.kernel.exceptions.UnsupportedTableFeatureException}.
 *
 * <p>Extends the shaded counterpart directly so {@code instanceof
 * kerneljvm.io.delta.kernel.exceptions.UnsupportedTableFeatureException} still matches
 * wrapper instances.
 */
public class UnsupportedTableFeatureException
        extends kerneljvm.io.delta.kernel.exceptions.UnsupportedTableFeatureException {

    public UnsupportedTableFeatureException(
            String tablePath, Set<String> unsupportedFeatures, String message) {
        super(tablePath, unsupportedFeatures, message);
    }

    public UnsupportedTableFeatureException(
            String tablePath, String unsupportedFeature, String message) {
        super(tablePath, unsupportedFeature, message);
    }
}
