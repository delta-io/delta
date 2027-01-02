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

/**
 * Drop-in wrapper for {@code io.delta.kernel.exceptions.TableNotFoundException}.
 *
 * <p>Extends the shaded counterpart directly so {@code instanceof
 * kerneljvm.io.delta.kernel.exceptions.TableNotFoundException} still matches wrapper
 * instances.
 */
public class TableNotFoundException
        extends kerneljvm.io.delta.kernel.exceptions.TableNotFoundException {

    public TableNotFoundException(String tablePath) {
        super(tablePath);
    }

    public TableNotFoundException(String tablePath, String context) {
        super(tablePath, context);
    }

    public TableNotFoundException(String tablePath, String context, Throwable cause) {
        super(tablePath, context);
        initCause(cause);
    }
}
