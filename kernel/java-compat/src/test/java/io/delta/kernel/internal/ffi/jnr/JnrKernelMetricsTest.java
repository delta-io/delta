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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.delta.unified_kernel.metrics.MetricEvent;
import io.delta.kernel.metrics.KernelMetricEvent;
import java.lang.reflect.RecordComponent;
import java.util.Arrays;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

class JnrKernelMetricsTest {
    /**
     * Number of passes over every event. Pass {@code n} picks enum constant and sealed variant
     * {@code n % count}, so this must be at least the largest enum or sealed variant count.
     */
    private static final int VARIANT_ROUNDS = 8;

    @Test
    void everyEventPreservesEveryField() throws Exception {
        for (int round = 0; round < VARIANT_ROUNDS; round++) {
            for (Class<?> variant : eventVariants(MetricEvent.class).toList()) {
                assertTranslationPreservesFields(variant, round);
            }
        }
    }

    @Test
    void variantRoundsCoverEveryEnumConstantAndSealedVariant() {
        eventVariants(MetricEvent.class)
                .flatMap(variant -> Arrays.stream(variant.getRecordComponents()))
                .map(RecordComponent::getType)
                .forEach(JnrKernelMetricsTest::assertRoundsCover);
    }

    private static void assertRoundsCover(Class<?> type) {
        if (type.isEnum()) {
            assertTrue(type.getEnumConstants().length <= VARIANT_ROUNDS, type.getName());
        } else if (type.isSealed()) {
            assertTrue(type.getPermittedSubclasses().length <= VARIANT_ROUNDS, type.getName());
            Arrays.stream(type.getPermittedSubclasses())
                    .forEach(JnrKernelMetricsTest::assertRoundsCover);
        } else if (type.isRecord()) {
            Arrays.stream(type.getRecordComponents())
                    .forEach(field -> assertRoundsCover(field.getType()));
        }
    }

    private static void assertTranslationPreservesFields(Class<?> variant, int round)
            throws Exception {
        RecordComponent[] fields = variant.getRecordComponents();
        Class<?>[] types = new Class<?>[fields.length];
        Object[] values = new Object[fields.length];
        AtomicLong nextLong = new AtomicLong(1);
        for (int index = 0; index < fields.length; index++) {
            types[index] = fields[index].getType();
            values[index] = sampleValue(types[index], nextLong, round);
        }
        MetricEvent event = (MetricEvent) variant.getConstructor(types).newInstance(values);
        KernelMetricEvent translated = JnrKernelMetrics.toJava(event);
        assertEquals(variant.getSimpleName(), translated.getClass().getSimpleName());
        for (RecordComponent field : fields) {
            Object actual = translated.getClass().getMethod(field.getName()).invoke(translated);
            Object expected = field.getAccessor().invoke(event);
            if (expected instanceof Enum<?> value) {
                assertEquals(value.name(), ((Enum<?>) actual).name(), field.getName());
            } else {
                assertValueEquals(expected, actual);
            }
        }
    }

    private static Object sampleValue(Class<?> type, AtomicLong nextLong, int round)
            throws Exception {
        if (type == long.class) return nextLong.getAndIncrement();
        if (type == boolean.class) return true;
        if (type == UUID.class) return new UUID(1, nextLong.getAndIncrement());
        if (type == Optional.class) {
            return round % 2 == 0 ? Optional.of("request") : Optional.empty();
        }
        if (type.isEnum()) {
            Object[] constants = type.getEnumConstants();
            return constants[round % constants.length];
        }
        if (type.isSealed()) {
            Class<?>[] permitted = type.getPermittedSubclasses();
            return sampleValue(permitted[round % permitted.length], nextLong, round);
        }
        RecordComponent[] fields = type.getRecordComponents();
        Class<?>[] types = new Class<?>[fields.length];
        Object[] values = new Object[fields.length];
        for (int i = 0; i < fields.length; i++) {
            types[i] = fields[i].getType();
            values[i] = sampleValue(types[i], nextLong, round);
        }
        return type.getConstructor(types).newInstance(values);
    }

    private static void assertValueEquals(Object expected, Object actual) throws Exception {
        if (expected.getClass().isRecord()) {
            assertEquals(expected.getClass().getSimpleName(), actual.getClass().getSimpleName());
            for (RecordComponent field : expected.getClass().getRecordComponents()) {
                assertValueEquals(field.getAccessor().invoke(expected),
                    actual.getClass().getMethod(field.getName()).invoke(actual));
            }
        } else if (expected instanceof Enum<?> value) {
            assertEquals(value.name(), ((Enum<?>) actual).name());
        } else {
            assertEquals(expected, actual);
        }
    }

    private static Stream<Class<?>> eventVariants(Class<?> type) {
        if (type.isRecord()) return Stream.of(type);
        return Arrays.stream(type.getPermittedSubclasses())
                .flatMap(JnrKernelMetricsTest::eventVariants);
    }

    @Test
    void mergesRustLoadTypesOnlyAtCompatibilityBoundary() {
        for (MetricEvent.LogSegmentLoadType type : MetricEvent.LogSegmentLoadType.values()) {
            KernelMetricEvent.LogSegmentLoadFailure event =
                    (KernelMetricEvent.LogSegmentLoadFailure) JnrKernelMetrics.toJava(
                            new MetricEvent.LogSegmentLoadFailure(
                                    MetricEvent.TableType.CATALOG_MANAGED, type, 53,
                                    new UUID(1, 2), Optional.empty()));
            assertEquals(KernelMetricEvent.LoadType.valueOf(type.name()), event.loadType());
            assertEquals(53, event.durationNs());
        }
        for (MetricEvent.SnapshotLoadType type : MetricEvent.SnapshotLoadType.values()) {
            KernelMetricEvent.SnapshotBuildFailure event =
                    (KernelMetricEvent.SnapshotBuildFailure) JnrKernelMetrics.toJava(
                            new MetricEvent.SnapshotBuildFailure(
                                    MetricEvent.TableType.PATH_BASED, type, 53,
                                    new UUID(1, 2), Optional.empty()));
            assertEquals(KernelMetricEvent.LoadType.valueOf(type.name()), event.loadType());
            assertEquals(53, event.durationNs());
        }
    }

    @Test
    void rejectsNullBeforeBindingNativeCallbacks() {
        assertThrows(NullPointerException.class, () -> JnrKernelMetrics.bind(null));
        assertThrows(NullPointerException.class, () -> JnrKernelMetrics.toJava(null));
    }
}
