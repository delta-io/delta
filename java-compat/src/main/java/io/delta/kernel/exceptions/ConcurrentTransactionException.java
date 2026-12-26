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
 * Drop-in wrapper for {@code io.delta.kernel.exceptions.ConcurrentTransactionException}.
 *
 * <p>Raised when committing a transaction whose idempotent-write id ({@code applicationId},
 * {@code transactionVersion} -- see {@link
 * io.delta.kernel.transaction.UpdateTableTransactionBuilder#withTransactionId}) has already been
 * committed. Callers that set a transaction id treat this as an idempotent skip (e.g. a streaming
 * sink replaying an already-committed epoch).
 *
 * <p>Unlike most exception wrappers in this layer, this one extends the wrapper {@link
 * ConcurrentWriteException} rather than the kerneljvm {@code ConcurrentTransactionException}:
 * the kerneljvm class only exposes an {@code (applicationId, version, lastUpdated)} constructor
 * with no getters,
 * so a kerneljvm throw cannot be faithfully reconstructed into that shape. Instead the JVM-backend
 * commit glue translates the kerneljvm throw into this type, preserving the original message and
 * cause (see {@code JvmTransaction#commit}).
 */
public class ConcurrentTransactionException extends ConcurrentWriteException {

    public ConcurrentTransactionException(String message) {
        super(message);
    }

    public ConcurrentTransactionException(String message, Throwable cause) {
        super(message, cause);
    }
}
