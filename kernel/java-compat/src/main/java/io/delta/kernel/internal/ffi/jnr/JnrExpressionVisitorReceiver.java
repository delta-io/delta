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

package io.delta.kernel.internal.ffi.jnr;

import io.delta.unified_kernel.internal.ffi.UpcallGuard;

import jnr.ffi.Pointer;

import io.delta.unified_kernel.internal.ffi.bindings.PredicatePushVisitorFn;
import io.delta.kernel.visitor.expressions.ExpressionVisitor;

/**
 * Bridges the kernel's {@code engine_predicate_visitor_fn} upcall to a typed
 * engine-side {@link ExpressionVisitor}.
 *
 * <p>UpcallGuard contract: any Java exception thrown by the typed
 * walk is captured and the call returns the sentinel {@code -1}; the kernel
 * surfaces a failed visit and the caller rethrows after draining the guard.
 */
public final class JnrExpressionVisitorReceiver<T> implements PredicatePushVisitorFn {

    private final T predicate;
    private final ExpressionVisitor<T> visitor;
    private final UpcallGuard guard;

    public JnrExpressionVisitorReceiver(
            T predicate, ExpressionVisitor<T> visitor, UpcallGuard guard) {
        this.predicate = predicate;
        this.visitor = visitor;
        this.guard = guard;
    }

    @Override
    public long call(Pointer engineData, Pointer state) {
        return guard.runWith(
            () -> visitor.visit(predicate, new JnrExpressionItemVisitor(state)),
            -1L);
    }
}
