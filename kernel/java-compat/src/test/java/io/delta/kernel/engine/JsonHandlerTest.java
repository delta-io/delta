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

package io.delta.kernel.engine;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.util.NoSuchElementException;
import java.util.Optional;

import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class JsonHandlerTest {
    @Test
    void wrappingNullMatchesParquetHandler() {
        assertNull(JsonHandler.wrap(null));
        assertNull(ParquetHandler.wrap(null));
    }

    @Test
    void readerIOExceptionUsesSameWrapperAsParquetHandler() {
        var failure = new IOException("reader failed");
        // Inject the reader's checked failure to test only the compatibility adapter.
        var delegate = (kerneljvm.io.delta.kernel.engine.JsonHandler) Proxy.newProxyInstance(
            getClass().getClassLoader(),
            new Class<?>[] {kerneljvm.io.delta.kernel.engine.JsonHandler.class},
            (proxy, method, args) -> { throw failure; });
        var handler = JsonHandler.wrap(delegate);
        var files = new CloseableIterator<FileStatus>() {
            @Override public boolean hasNext() { return false; }
            @Override public FileStatus next() { throw new NoSuchElementException(); }
            @Override public void close() {}
        };
        var error = assertThrows(RuntimeException.class, () -> handler.readJsonFiles(
            files, new StructType(), Optional.empty()));
        assertEquals(RuntimeException.class, error.getClass());
        assertSame(failure, error.getCause());
    }
}
