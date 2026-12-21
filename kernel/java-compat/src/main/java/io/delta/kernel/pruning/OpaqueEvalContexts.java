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

package io.delta.kernel.pruning;

import io.delta.kernel.internal.pruning.OpaqueEvalContextSpi;

/**
 * Internal-use accessor for {@link OpaqueEvalContext}'s backend SPI.
 *
 * <p>Bridges the package-private {@code OpaqueEvalContext.spi()} accessor
 * out to the JNR visitor, which hands the context callbacks to
 * {@code visit_predicate_opaque_with_eval} at visit time.
 *
 * <p><b>Not for engine use.</b> Engines should never call this directly --
 * the only supported way to consume an {@link OpaqueEvalContext} is via
 * {@link io.delta.kernel.visitor.expressions.KernelExpressionVisitor#withEvalContext}.
 */
public final class OpaqueEvalContexts {

    private OpaqueEvalContexts() {}

    /** Returns the backend SPI behind {@code ctx}. */
    public static OpaqueEvalContextSpi spi(OpaqueEvalContext ctx) {
        return ctx.spi();
    }
}
