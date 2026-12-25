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
 * Drop-in wrapper for {@code io.delta.kernel.exceptions.KernelException}.
 *
 * <p>Unlike value-type wrappers in this layer, exception wrappers {@code extends} their shaded
 * counterparts rather than holding a delegate. That way:
 *
 * <ul>
 *   <li>A caller's {@code catch (kerneljvm.io.delta.kernel.exceptions.KernelException)}
 *       catches wrapper instances (wrapper is a subclass of shaded).
 *   <li>Existing code that references {@code io.delta.kernel.exceptions.KernelException} by
 *       FQCN (e.g. {@code RustKernelException extends KernelException}) keeps compiling; those
 *       references resolve to this wrapper.
 * </ul>
 *
 * <p>The inverse direction -- a {@code catch (io.delta.kernel.exceptions.KernelException)}
 * catching raw shaded throws -- is NOT satisfied by this wrapper alone. Internal FFI glue that
 * invokes shaded kernel APIs is responsible for translating shaded throws into wrapper
 * instances (typically via {@code catch (shaded.X) { throw new wrapper.X(...); }}). That
 * translation lives outside this wrapper layer.
 */
public class KernelException extends kerneljvm.io.delta.kernel.exceptions.KernelException {

    public KernelException() {
        super();
    }

    public KernelException(String message) {
        super(message);
    }

    public KernelException(Throwable cause) {
        super(cause);
    }

    public KernelException(String message, Throwable cause) {
        super(message, cause);
    }
}
