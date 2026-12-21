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

import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import io.delta.kernel.proto.plan.PlanOuterClass.Operator;
import io.delta.kernel.proto.plan.PlanOuterClass.Plan;
import io.delta.kernel.proto.plan.PlanOuterClass.PlanNode;
import io.delta.kernel.proto.plan.PlanOuterClass.ValuesNode;
import io.delta.kernel.proto.plan.PlanOuterClass.ValuesRow;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

class MockFilesystemPlanExecutorTest {
    @TempDir Path tempDir;

    @Test
    void listingUsesInclusiveFilenameMarker() throws Exception {
        var names = List.of(".hidden", "a space.json", "a%.json", "a.json", "b/0.json",
            "\ue000.json", "\ud800\udc00.json");
        for (String name : names) {
            Path file = tempDir.resolve(name);
            Files.createDirectories(file.getParent());
            Files.writeString(file, "{}");
        }
        var expected = List.of(".hidden", "a space.json", "a%.json", "a.json", "b",
                "\ue000.json", "\ud800\udc00.json").stream()
            .map(name -> tempDir.resolve(name).toUri().toString()).toList();
        var executor = new MockFilesystemPlanExecutor();
        assertEquals(expected,
            locations(executor, tempDir.resolve(".hidden").toUri().toString()));
    }

    @Test
    void listingFiltersByUtf8FilenameOrder() throws Exception {
        Path ascii = Files.writeString(tempDir.resolve("a.json"), "{}");
        Path bmp = Files.writeString(tempDir.resolve("\ue000.json"), "{}");
        Path supplementary = Files.writeString(tempDir.resolve("\ud800\udc00.json"), "{}");
        var executor = new MockFilesystemPlanExecutor();
        // UTF-8 orders the BMP name before the supplementary name; UTF-16 reverses them.
        assertEquals(List.of(bmp.toUri().toString(), supplementary.toUri().toString()),
            locations(executor, bmp.toUri().toString()));
        assertEquals(List.of(supplementary.toUri().toString()),
            locations(executor, supplementary.toUri().toString()));
        assertEquals(List.of(supplementary.toUri().toString()),
            locations(executor, tempDir.resolve("\uf000.json").toUri().toString()));
        assertEquals(List.of(ascii.toUri().toString(), bmp.toUri().toString(),
                supplementary.toUri().toString()), locations(executor, ascii.toUri().toString()));
    }

    @Test
    void listingWithTrailingSlashIsNonRecursive() throws Exception {
        Path directory = Files.createDirectory(tempDir.resolve("b"));
        Path child = Files.writeString(directory.resolve("child.json"), "{}");
        Path nested = Files.createDirectory(directory.resolve("nested"));
        Files.writeString(nested.resolve("grandchild.json"), "{}");
        Files.writeString(tempDir.resolve("c.json"), "{}");
        var executor = new MockFilesystemPlanExecutor();
        assertEquals(List.of(child.toUri().toString(), nested.toUri().toString()),
            locations(executor, directory.toUri().toString()));
    }

    @Test
    void listingRejectsMissingParent() {
        var executor = new MockFilesystemPlanExecutor();
        assertThrows(UncheckedIOException.class,
            () -> executor.listFiles(tempDir.resolve("missing/marker.json").toUri().toString()));
    }

    @Test
    void emptyValuesReturnsNoBatches() throws Exception {
        var plan = values(ValuesNode.getDefaultInstance());
        try (var batches = new MockFilesystemPlanExecutor().executeQuery(plan)) {
            assertFalse(batches.hasNext());
        }
    }

    @Test
    void nonemptyValuesRemainsUnsupported() {
        var plan = values(ValuesNode.newBuilder().addRows(ValuesRow.getDefaultInstance()).build());
        assertThrows(UnsupportedOperationException.class,
            () -> new MockFilesystemPlanExecutor().executeQuery(plan));
    }

    private static Plan values(ValuesNode values) {
        return Plan.newBuilder().addNodes(PlanNode.newBuilder()
            .setOp(Operator.newBuilder().setValues(values))).build();
    }

    private static List<String> locations(MockFilesystemPlanExecutor executor, String url)
            throws Exception {
        var result = new ArrayList<String>();
        try (var files = executor.listFiles(url)) {
            while (files.hasNext()) {
                result.add(files.next().getLocation());
            }
        }
        return result;
    }
}
