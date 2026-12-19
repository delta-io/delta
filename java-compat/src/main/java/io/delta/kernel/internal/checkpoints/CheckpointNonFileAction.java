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

package io.delta.kernel.internal.checkpoints;

import io.delta.kernel.internal.actions.DomainMetadata;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.actions.SetTransaction;

import java.util.Objects;

/** One typed non-file action retained in a V2 checkpoint hint. */
public final class CheckpointNonFileAction {
    public enum Kind {
        METADATA,
        PROTOCOL,
        TRANSACTION,
        DOMAIN_METADATA,
        CHECKPOINT_METADATA
    }

    public interface Visitor<R> {
        R visitMetadata(Metadata value);
        R visitProtocol(Protocol value);
        R visitTransaction(SetTransaction value);
        R visitDomainMetadata(DomainMetadata value);
        R visitCheckpointMetadata(CheckpointMetadata value);
    }

    private final io.delta.unified_kernel.snapshot.CheckpointNonFileAction value;

    private CheckpointNonFileAction(
        io.delta.unified_kernel.snapshot.CheckpointNonFileAction value) {
        this.value = Objects.requireNonNull(value, "value");
    }

    /** Wraps an immutable Unified Kernel action without copying it. */
    public static CheckpointNonFileAction fromKernel(
            io.delta.unified_kernel.snapshot.CheckpointNonFileAction value) {
        return new CheckpointNonFileAction(value);
    }

    /** Returns the underlying immutable action. */
    public io.delta.unified_kernel.snapshot.CheckpointNonFileAction toKernel() { return value; }

    public static CheckpointNonFileAction metadata(Metadata value) {
        return fromKernel(io.delta.unified_kernel.snapshot.CheckpointNonFileAction.metadata(
            value.toKernel()));
    }

    public static CheckpointNonFileAction protocol(Protocol value) {
        return fromKernel(io.delta.unified_kernel.snapshot.CheckpointNonFileAction.protocol(
            value.toKernel()));
    }

    public static CheckpointNonFileAction transaction(SetTransaction value) {
        return fromKernel(io.delta.unified_kernel.snapshot.CheckpointNonFileAction.transaction(
            value.toKernel()));
    }

    public static CheckpointNonFileAction domainMetadata(DomainMetadata value) {
        return fromKernel(io.delta.unified_kernel.snapshot.CheckpointNonFileAction.domainMetadata(
            value.toKernel()));
    }

    public static CheckpointNonFileAction checkpointMetadata(CheckpointMetadata value) {
        return fromKernel(
            io.delta.unified_kernel.snapshot.CheckpointNonFileAction.checkpointMetadata(
            value.toKernel()));
    }

    public Kind getKind() { return Kind.valueOf(value.getKind().name()); }

    public <R> R accept(Visitor<R> visitor) {
        Objects.requireNonNull(visitor, "visitor");
        return value.accept(
            new io.delta.unified_kernel.snapshot.CheckpointNonFileAction.Visitor<R>() {
            @Override
            public R visitMetadata(io.delta.unified_kernel.snapshot.Metadata action) {
                return visitor.visitMetadata(Metadata.fromKernel(action));
            }
            @Override
            public R visitProtocol(io.delta.unified_kernel.Snapshot.Protocol action) {
                return visitor.visitProtocol(Protocol.fromKernel(action));
            }
            @Override
            public R visitTransaction(io.delta.unified_kernel.snapshot.SetTransaction action) {
                return visitor.visitTransaction(SetTransaction.fromKernel(action));
            }
            @Override
            public R visitDomainMetadata(io.delta.unified_kernel.Snapshot.DomainMetadata action) {
                return visitor.visitDomainMetadata(DomainMetadata.fromKernel(action));
            }
            @Override
            public R visitCheckpointMetadata(
                io.delta.unified_kernel.snapshot.CheckpointMetadata action) {
                return visitor.visitCheckpointMetadata(CheckpointMetadata.fromKernel(action));
            }
        });
    }
}
