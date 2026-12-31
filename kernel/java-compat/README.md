# Delta Kernel Java Compatibility Layer

This folder contains the compatibility layer that allows the Unified Kernel to act as a drop-in
replacement for the Java Kernel (`io.delta.kernel.*`). It is co-versioned with Java Kernel via the
root `version.sbt`.

> **Warning:** This module is currently experimental and should not be used in production. APIs,
> packaging, and build configuration are subject to change.

## Overview

- **`kernelJavaCompat` (`delta-kernel-java-compat`)** — Drop-in `io.delta.kernel.*` wrapper surface
  and backend adapters (`jnr` backed by Unified Kernel, plus a `jvm` fallback delegating to a
  privately shaded Java Kernel under `kerneljvm.io.delta.*`). Select a backend via
  `-Ddelta.kernel.engine=jnr` (default) or `-Ddelta.kernel.engine=jvm`.
- **`kernelShadedApi` (`delta-kernel-shaded-api`)** — sbt assembly project that relocates the
  in-tree `delta-kernel-{api,defaults,unitycatalog}` and `delta-storage` JARs into
  `kerneljvm.io.delta.*`.

## Building

Requires JDK 17+ and sbt (`build/sbt` from the repository root), with `io.delta:unified-kernel`
available in your local Maven repository (or override coordinates via
`-DunifiedKernelGroupId=...`, `-DunifiedKernelArtifactId=...`, `-DunifiedKernelVersion=...`):

```bash
# Build the shaded JVM backing JAR (no unified-kernel dependency required)
build/sbt kernelShadedApi/packageBin

# Compile and test the compatibility layer
build/sbt kernelJavaCompat/test

# Run tests against the JVM fallback backend
build/sbt -Ddelta.kernel.engine=jvm kernelJavaCompat/test

# Publish both artifacts to local Maven repository (~/.m2)
build/sbt -DpublishKernelJavaCompat=true kernelShadedApi/publishM2 kernelJavaCompat/publishM2
```
