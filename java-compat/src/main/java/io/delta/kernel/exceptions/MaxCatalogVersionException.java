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
 * Indicates that maxCatalogVersion does not match the table's catalog-managed state.
 *
 * <p>Extends the wrapper base so specific and general Kernel catch blocks match both backends.
 */
public class MaxCatalogVersionException extends KernelException {

    public MaxCatalogVersionException(String message) {
        super(message);
    }

    public MaxCatalogVersionException(String message, Throwable cause) {
        super(message, cause);
    }
}
