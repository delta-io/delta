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

package io.delta.kernel.util;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.stream.Stream;

/**
 * Shared helper for tests that need a writable copy of a read-only test
 * resource (e.g. a Delta table fixture from {@code src/test/resources/}).
 * Replaces the four near-identical {@code copyFixture} implementations that
 * had drifted on exception wrapping ({@code RuntimeException} vs
 * {@code UncheckedIOException}).
 */
public final class FixtureSeeder {

    private FixtureSeeder() {}

    /**
     * Recursively copy {@code source} into {@code destination}, creating
     * {@code destination} (and any missing parents) if absent. Returns
     * the destination's absolute path as a string for convenience.
     */
    public static String copyDirectory(Path source, Path destination) throws IOException {
        Files.createDirectories(destination);
        try (Stream<Path> walk = Files.walk(source)) {
            walk.forEach(p -> {
                Path target = destination.resolve(source.relativize(p).toString());
                try {
                    if (Files.isDirectory(p)) {
                        Files.createDirectories(target);
                    } else {
                        Files.copy(p, target, StandardCopyOption.REPLACE_EXISTING);
                    }
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        }
        return destination.toAbsolutePath().toString();
    }

    /**
     * Convenience overload that resolves {@code sourcePath} via {@link Paths#get}
     * before delegating to {@link #copyDirectory(Path, Path)}.
     */
    public static String copyDirectory(String sourcePath, Path destination) throws IOException {
        return copyDirectory(Paths.get(sourcePath), destination);
    }
}
