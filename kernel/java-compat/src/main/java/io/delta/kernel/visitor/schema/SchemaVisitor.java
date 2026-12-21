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

package io.delta.kernel.visitor.schema;

/**
 * Engine-side visitor that encodes a schema of type {@code S} into a kernel schema
 * by calling the appropriate methods on a {@link SchemaItemVisitor}.
 * <p>
 * Implementations must perform a post-order (children-before-parents) traversal,
 * since {@link SchemaItemVisitor#visitStruct} requires the IDs of child fields
 * to be available before the struct can be created.
 *
 * <p>
 * <b>Why this interface exists:</b> {@code io.delta.kernel} uses
 * {@code ScanBuilder.withReadSchema(StructType)} -- no visitor is needed because the kernel
 * and caller share the JVM and the same {@code StructType} class. In the Rust-backed API,
 * the engine's schema type cannot cross the C ABI boundary directly, so we use this
 * visitor -- analogous to {@link ExpressionVisitor} for predicates -- to encode the schema
 * into kernel-native memory via {@link SchemaItemVisitor}.
 *
 * @param <S> the engine's schema representation type
 */
public interface SchemaVisitor<S> {
    /**
     * Walk {@code schema} and register each field via {@code visitor}.
     *
     * @param schema  the engine schema to encode
     * @param visitor the item visitor that creates kernel schema elements
     * @return the root schema ID (result of the final {@link SchemaItemVisitor#visitStruct} call)
     */
    long visit(S schema, SchemaItemVisitor visitor);
}
