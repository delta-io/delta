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

import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import io.delta.unified_kernel.internal.ffi.bindings.FrameEventFn;
import io.delta.kernel.internal.ffi.jnr.spi.JnrDefaultEngineSpi;
import io.delta.kernel.internal.ffi.jnr.spi.JnrTableManagerSpi;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.TestResourceUtil;
import io.delta.kernel.Snapshot;
import io.delta.kernel.engine.Engine;
import jnr.ffi.Pointer;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** End-to-end coverage for the JNR frame-event ABI trampoline. */
@JnrOnly
class JnrFrameReportingTest {
    private static final int OPEN = 0;
    private static final int CLOSE = 1;
    private static final String TABLE_PATH = TestResourceUtil.getResourcePath(
        JnrFrameReportingTest.class, "/basic_append/delta");
    private static final CopyOnWriteArrayList<CapturedEvent> EVENTS =
        new CopyOnWriteArrayList<>();
    private static final FrameEventFn CALLBACK = JnrFrameReportingTest::capture;

    @Test
    void reportsBalancedSynchronousFramesWithCopiedNames() {
        assertTrue(JnrEnv.enableFrameReporting(CALLBACK));
        AtomicInteger replacementCalls = new AtomicInteger();
        FrameEventFn replacement =
            (eventType, spanId, namePtr, nameLen) -> replacementCalls.incrementAndGet();
        assertFalse(JnrEnv.enableFrameReporting(replacement));
        EVENTS.clear();

        JnrTableManagerSpi tableManager = new JnrTableManagerSpi();
        try (Engine engine = new JnrDefaultEngineSpi().createForPath(TABLE_PATH);
             Snapshot snapshot = tableManager.loadSnapshot(engine, TABLE_PATH)) {
            assertEquals(1L, snapshot.getVersion());
        }

        assertFalse(EVENTS.isEmpty());
        Map<Long, ArrayDeque<CapturedEvent>> stacks = new HashMap<>();
        List<String> closedNames = new ArrayList<>();
        for (CapturedEvent event : EVENTS) {
            ArrayDeque<CapturedEvent> stack =
                stacks.computeIfAbsent(event.threadId, ignored -> new ArrayDeque<>());
            if (event.eventType == OPEN) {
                assertFalse(event.name.isEmpty());
                stack.push(event);
            } else {
                assertEquals(CLOSE, event.eventType);
                assertFalse(stack.isEmpty(), "CLOSE must have a matching OPEN");
                CapturedEvent open = stack.pop();
                assertEquals(open.spanId, event.spanId);
                assertEquals(open.threadId, event.threadId);
                closedNames.add(open.name);
            }
        }
        assertTrue(stacks.values().stream().allMatch(ArrayDeque::isEmpty),
            "all OPEN events must close");
        assertTrue(closedNames.contains("snap.build"), closedNames.toString());
        assertEquals(0, replacementCalls.get());
    }

    private static void capture(int eventType, long spanId, Pointer namePtr, long nameLen) {
        String name = "";
        if (eventType == OPEN) {
            byte[] bytes = new byte[Math.toIntExact(nameLen)];
            namePtr.get(0, bytes, 0, bytes.length);
            name = new String(bytes, StandardCharsets.UTF_8);
        }
        EVENTS.add(new CapturedEvent(
            eventType, spanId, name, Thread.currentThread().getId()));
    }

    private static final class CapturedEvent {
        private final int eventType;
        private final long spanId;
        private final String name;
        private final long threadId;

        private CapturedEvent(int eventType, long spanId, String name, long threadId) {
            this.eventType = eventType;
            this.spanId = spanId;
            this.name = name;
            this.threadId = threadId;
        }
    }
}
