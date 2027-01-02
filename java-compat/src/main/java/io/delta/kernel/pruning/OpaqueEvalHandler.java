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

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.VectorSchemaRoot;

/**
 * Engine-supplied evaluator for one opaque predicate operator (e.g.
 * {@code STARTS_WITH}, {@code LIKE}). Registered on {@link OpaqueEvalContext};
 * kernel invokes {@link #evaluate} for both row-time eval ({@link EvalMode#ROW})
 * and stats-based file pruning ({@link EvalMode#STATS}).
 *
 * <p>Args arrive pre-evaluated as a {@link VectorSchemaRoot} with one column per
 * arg ({@code arg0}, {@code arg1}, ... in declaration order). Handlers must be
 * thread-safe; kernel does not serialize calls across batches or files.
 *
 * <p>Arg shapes by mode:
 * <ul>
 *   <li>{@link EvalMode#ROW}: column args carry the column's natural type,
 *       literals broadcast per-row, predicates arrive boolean.
 *   <li>{@link EvalMode#STATS}: column args are 4-field {@code StructArray}s
 *       cracked by index -- {@code f0}=min, {@code f1}=max (column type, null
 *       when kernel had no type hint), {@code f2}=nullcount, {@code f3}=rowcount
 *       ({@code Int64}, all-null when not tracked). Literals pass through;
 *       predicates arrive boolean.
 * </ul>
 */
@FunctionalInterface
public interface OpaqueEvalHandler {

    /**
     * Evaluate the opaque predicate over one batch of pre-evaluated args.
     *
     * @param args      args batch (one column per arg); row count is the number of
     *                  verdicts kernel expects.
     * @param mode      row-data vs per-file-stats evaluation.
     * @param inverted  whether kernel is evaluating {@code NOT op(args)}. In ROW the
     *                  handler returns {@code !op} per row; in STATS it may abstain
     *                  (all-null) when it can't reason about negation -- null = keep.
     * @param allocator allocator the engine must use for the returned vector; kernel
     *                  owns the result and releases it via the Arrow C Data Interface. Args use
     *                  an internal unbounded root and are charged to the foreign sibling branch;
     *                  they cannot be zero-copy transferred here via Arrow TransferPair.
     * @return per-row verdicts (length == {@code args.getRowCount()}): {@code true} =
     *         keep, {@code false} = skip, null = unknown (kernel keeps, like SQL NULL).
     */
    BitVector evaluate(
        VectorSchemaRoot args, EvalMode mode, boolean inverted, BufferAllocator allocator);
}
