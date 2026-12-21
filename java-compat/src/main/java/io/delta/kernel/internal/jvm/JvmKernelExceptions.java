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

package io.delta.kernel.internal.jvm;

import io.delta.kernel.exceptions.UnsupportedProtocolVersionException;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.internal.jvm.utils.CloseableIteratorAdapter;

import java.io.IOException;
import java.util.function.Supplier;

/**
 * Translates {@code kerneljvm} kernel exceptions into their drop-in wrapper equivalents at the
 * JVM-backend bridge boundary.
 *
 * <p>The wrapper exception types under {@code io.delta.kernel.exceptions.*} {@code extend} the
 * {@code kerneljvm} kernel types they wrap. A subclass does not match a superclass instance, so a
 * caller's {@code catch (io.delta.kernel.exceptions.X)} does NOT catch a raw {@code kerneljvm.X}
 * throw. Bridge methods that invoke kerneljvm kernel APIs must therefore re-throw the equivalent
 * wrapper instance; this helper centralizes that mapping so every boundary translates identically.
 *
 * <p>Subtypes that a caller distinguishes are reconstructed as their specific wrapper. Everything
 * else folds to the base {@link io.delta.kernel.exceptions.KernelException} (preserving the message
 * and chaining the original as cause), which still satisfies {@code catch (KernelException)}. No
 * caller in the codebase catches a raw {@code kerneljvm} subtype, so folding is safe.
 */
public final class JvmKernelExceptions {

    private JvmKernelExceptions() {}

    /**
     * Map a thrown {@code kerneljvm} {@code KernelException} to its wrapper equivalent. The return
     * type is the {@code kerneljvm} base (the common supertype of every wrapper), so callers use it
     * as {@code throw JvmKernelExceptions.translate(e);}.
     */
    public static kerneljvm.io.delta.kernel.exceptions.KernelException translate(
            kerneljvm.io.delta.kernel.exceptions.KernelException e) {
        if (e instanceof kerneljvm.io.delta.kernel.exceptions.UnsupportedProtocolVersionException) {
            kerneljvm.io.delta.kernel.exceptions.UnsupportedProtocolVersionException u =
                (kerneljvm.io.delta.kernel.exceptions.UnsupportedProtocolVersionException) e;
            UnsupportedProtocolVersionException.ProtocolVersionType type =
                u.getVersionType()
                    == kerneljvm.io.delta.kernel.exceptions.UnsupportedProtocolVersionException
                        .ProtocolVersionType.READER
                    ? UnsupportedProtocolVersionException.ProtocolVersionType.READER
                    : UnsupportedProtocolVersionException.ProtocolVersionType.WRITER;
            UnsupportedProtocolVersionException translated =
                new UnsupportedProtocolVersionException(
                    u.getTablePath(), u.getMinReaderVersion(), u.getMinWriterVersion(), type);
            translated.initCause(u);
            return translated;
        }
        if (e instanceof kerneljvm.io.delta.kernel.exceptions.UnsupportedTableFeatureException) {
            kerneljvm.io.delta.kernel.exceptions.UnsupportedTableFeatureException u =
                (kerneljvm.io.delta.kernel.exceptions.UnsupportedTableFeatureException) e;
            return new io.delta.kernel.exceptions.UnsupportedTableFeatureException(
                u.getTablePath(), u.getUnsupportedFeatures(), u.getMessage());
        }
        if (e instanceof
                kerneljvm.io.delta.kernel.exceptions.VersionToLoadAfterLatestCommitException) {
            io.delta.kernel.exceptions.VersionToLoadAfterLatestCommitException translated =
                new io.delta.kernel.exceptions.VersionToLoadAfterLatestCommitException(
                    e.getMessage());
            translated.initCause(e);
            return translated;
        }
        if (e instanceof kerneljvm.io.delta.kernel.exceptions.StartVersionNotFoundException) {
            kerneljvm.io.delta.kernel.exceptions.StartVersionNotFoundException s =
                (kerneljvm.io.delta.kernel.exceptions.StartVersionNotFoundException) e;
            return new io.delta.kernel.exceptions.StartVersionNotFoundException(
                s.getTablePath(), s.getStartVersionRequested(), s.getEarliestAvailableVersion());
        }
        if (e instanceof kerneljvm.io.delta.kernel.exceptions.MaxCatalogVersionException) {
            return new io.delta.kernel.exceptions.MaxCatalogVersionException(e.getMessage(), e);
        }
        if (e instanceof kerneljvm.io.delta.kernel.exceptions.TableNotFoundException) {
            kerneljvm.io.delta.kernel.exceptions.TableNotFoundException t =
                (kerneljvm.io.delta.kernel.exceptions.TableNotFoundException) e;
            return new io.delta.kernel.exceptions.TableNotFoundException(t.getTablePath());
        }
        if (e instanceof kerneljvm.io.delta.kernel.exceptions.MetadataChangedException) {
            io.delta.kernel.exceptions.MetadataChangedException translated =
                new io.delta.kernel.exceptions.MetadataChangedException();
            translated.initCause(e);
            return translated;
        }
        if (e instanceof kerneljvm.io.delta.kernel.exceptions.ProtocolChangedException) {
            return new io.delta.kernel.exceptions.ProtocolChangedException(
                e.getMessage(), e);
        }
        if (e instanceof kerneljvm.io.delta.kernel.exceptions.ConcurrentTransactionException) {
            // The kerneljvm form exposes no getters, so reconstruct from message + cause -- the
            // wrapper deliberately extends the wrapper ConcurrentWriteException (not the
            // kerneljvm type) for the same reason; see its class doc.
            return new io.delta.kernel.exceptions.ConcurrentTransactionException(e.getMessage(), e);
        }
        if (e instanceof kerneljvm.io.delta.kernel.exceptions.MaxCommitRetryLimitReachedException) {
            return new io.delta.kernel.exceptions.MaxCommitRetryLimitReachedException(
                e.getMessage(), e);
        }
        if (e instanceof kerneljvm.io.delta.kernel.exceptions.ConcurrentWriteException) {
            return new io.delta.kernel.exceptions.ConcurrentWriteException(e.getMessage(), e);
        }
        // Fallback for subtypes whose kerneljvm form exposes no accessors to reconstruct their
        // specific wrapper (e.g. InvalidTableException, which stores nothing) and for the base
        // KernelException itself. The original message and cause are preserved, so diagnostics stay
        // intact and catch (KernelException) still matches.
        return new io.delta.kernel.exceptions.KernelException(e.getMessage(), e);
    }

    /**
     * Open a kerneljvm iterator as a wrapper iterator, translating shaded
     * {@code KernelException}s thrown while opening or iterating it. Adapt elements with
     * {@link CloseableIterator#map}, as with {@link CloseableIteratorAdapter#wrap}.
     */
    static <T> CloseableIterator<T> translatingIterator(
            Supplier<kerneljvm.io.delta.kernel.utils.CloseableIterator<T>> open) {
        CloseableIterator<T> source;
        try {
            source = CloseableIteratorAdapter.wrap(open.get());
        } catch (kerneljvm.io.delta.kernel.exceptions.KernelException e) {
            throw translate(e);
        }
        return new CloseableIterator<T>() {
            @Override
            public boolean hasNext() {
                try {
                    return source.hasNext();
                } catch (kerneljvm.io.delta.kernel.exceptions.KernelException e) {
                    throw translate(e);
                }
            }

            @Override
            public T next() {
                try {
                    return source.next();
                } catch (kerneljvm.io.delta.kernel.exceptions.KernelException e) {
                    throw translate(e);
                }
            }

            @Override
            public void close() throws IOException {
                source.close();
            }
        };
    }
}
