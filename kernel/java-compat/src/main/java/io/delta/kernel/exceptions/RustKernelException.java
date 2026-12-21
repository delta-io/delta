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

import io.delta.kernel.exceptions.KernelException;

/**
 * Low-level carrier for a Rust kernel failure: the failing operation name plus the
 * kernel {@code KernelError} discriminant ({@code etype}) and message.
 *
 * <p>This type is <b>internal to the Unified Kernel</b>. The JNR layer produces it for
 * every Rust-side failure, and each public Unified Kernel API translates it -- via
 * {@code JnrErrors.translate} -- into a user-facing {@code io.delta.kernel.exceptions}
 * type before returning, keeping the translated exception's cause chain. It should not
 * be thrown directly out of a public API; when a Rust error has no more specific Java
 * equivalent it surfaces as the cause of a generic {@link KernelException}.
 *
 * <p>Extends {@link KernelException} so bridge-internal call sites that catch kernel
 * exceptions also catch Rust-originated errors without a separate catch clause.
 *
 * @apiNote When this exception wraps a Java-side failure (see {@link Throwable#getCause()}),
 *     the cause chain may include additional context from adapters or cleanup paths.
 */
public class RustKernelException extends KernelException {

    /** Sentinel for an exception constructed without a known kernel etype. */
    public static final int UNKNOWN_ETYPE = -1;

    private final String op;
    private final int etype;

    public RustKernelException(String message) {
        this(null, UNKNOWN_ETYPE, message);
    }

    public RustKernelException(String message, Throwable cause) {
        super(message, cause);
        this.op = null;
        this.etype = UNKNOWN_ETYPE;
    }

    public RustKernelException(String op, int etype, String message) {
        super(message);
        this.op = op;
        this.etype = etype;
    }

    /**
     * The failing kernel operation name (e.g. {@code "snapshot_builder_build"}), or
     * {@code null} when it was not captured.
     */
    public String op() {
        return op;
    }

    /**
     * The kernel {@code KernelError} discriminant that produced this error, or
     * {@link #UNKNOWN_ETYPE} when it was not captured (e.g. a Java-side failure
     * wrapped through the cause constructor). Values mirror {@code enum FFIKernelError}
     * in {@code delta_kernel_ffi.h}.
     */
    public int etype() {
        return etype;
    }
}
