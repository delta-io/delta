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

package io.delta.kernel.defaults.engine;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.lang.reflect.Modifier;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

/**
 * Pins the bytecode shape of {@link DefaultEngine}.
 *
 * <p>Callers compiled against the shaded Hadoop-backed {@code DefaultEngine} class emit
 * {@code invokestatic Methodref} for {@code create(Configuration)}; if this class were
 * an interface the JVM would throw {@code IncompatibleClassChangeError: must be
 * InterfaceMethodref constant} at runtime. This test guards against a silent revert to
 * interface form: there is no compile-time signal that would catch it, and no runtime
 * surface below the integration tests exercises this shape.
 */
@BackendParameterized
class DefaultEngineShapeTest {

    @Test
    void defaultEngine_isAbstractClass_notInterface() {
        assertFalse(DefaultEngine.class.isInterface(),
            "DefaultEngine must be a class, not an interface, so consumer bytecode using "
                + "invokestatic Methodref resolves without IncompatibleClassChangeError.");
        assertTrue(Modifier.isAbstract(DefaultEngine.class.getModifiers()),
            "DefaultEngine must remain abstract; concrete creation goes through the SPI.");
        assertTrue(Modifier.isPublic(DefaultEngine.class.getModifiers()),
            "DefaultEngine must remain a public type.");
    }

    @Test
    void createFromConfiguration_isPublicStatic() throws NoSuchMethodException {
        Method m = DefaultEngine.class.getDeclaredMethod(
            "create", org.apache.hadoop.conf.Configuration.class);
        int mods = m.getModifiers();
        assertTrue(Modifier.isPublic(mods),
            "DefaultEngine.create(Configuration) must be public.");
        assertTrue(Modifier.isStatic(mods),
            "DefaultEngine.create(Configuration) must be static so callers emit "
                + "invokestatic Methodref, not InterfaceMethodref.");
        assertFalse(Modifier.isAbstract(mods),
            "DefaultEngine.create(Configuration) must be concrete (it routes through the SPI).");
    }

    @Test
    void createFromTablePath_isPublicStatic() throws NoSuchMethodException {
        Method m = DefaultEngine.class.getDeclaredMethod("create", String.class);
        int mods = m.getModifiers();
        assertTrue(Modifier.isPublic(mods) && Modifier.isStatic(mods));
    }

    @Test
    void builder_isPublicStatic() throws NoSuchMethodException {
        Method m = DefaultEngine.class.getDeclaredMethod("builder", String.class);
        int mods = m.getModifiers();
        assertTrue(Modifier.isPublic(mods) && Modifier.isStatic(mods));
    }
}
