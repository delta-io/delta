/*
 * Copyright (2025) The Delta Lake Project Authors.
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
package org.apache.spark.sql.delta.v2.read;

import io.delta.kernel.exceptions.UnsupportedProtocolVersionException;
import java.util.Optional;
import org.apache.spark.sql.delta.DeltaErrors;

/** Converts Kernel's protocol-version errors into the error that the V1 connector throws. */
public final class DeltaV2ProtocolErrors {

  private DeltaV2ProtocolErrors() {}

  /**
   * Returns Delta's {@code InvalidProtocolVersionException} when the cause chain of the given
   * throwable has a Kernel {@link UnsupportedProtocolVersionException}, so V2 fails like V1. The
   * Kernel exception is its cause.
   */
  public static Optional<Throwable> toInvalidProtocolVersionError(Throwable t) {
    return findUnsupportedProtocolCause(t)
        .map(
            p -> {
              Throwable error =
                  DeltaErrors.invalidProtocolVersionError(
                      p.getTablePath(), p.getMinReaderVersion(), p.getMinWriterVersion());
              error.initCause(p);
              return error;
            });
  }

  /**
   * Walks the cause chain of the given throwable looking for a Kernel {@link
   * UnsupportedProtocolVersionException}.
   */
  private static Optional<UnsupportedProtocolVersionException> findUnsupportedProtocolCause(
      Throwable t) {
    for (Throwable current = t; current != null; current = current.getCause()) {
      if (current instanceof UnsupportedProtocolVersionException) {
        return Optional.of((UnsupportedProtocolVersionException) current);
      }
      if (current.getCause() == current) {
        break;
      }
    }
    return Optional.empty();
  }
}
