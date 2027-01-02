# Delta Kernel Java Compatibility Layer

This folder contains the compatibility layer that allows the Unified Kernel to act as a drop-in
replacement for the Java Kernel (`io.delta.kernel.*`).

> **Warning:** This module is currently experimental and should not be used in production. APIs,
> packaging, and build configuration are subject to change.

## Overview

- **`src/`** — Drop-in `io.delta.kernel.*` wrapper surface and backend adapters (`jnr` backed by
  Unified Kernel, plus a `jvm` fallback delegating to a privately shaded Java Kernel under
  `kerneljvm.io.delta.*`). Select a backend via `-Ddelta.kernel.engine=jnr` (default) or
  `-Ddelta.kernel.engine=jvm`.
- **`shaded-kernel/`** — Maven module that relocates `io.delta:delta-kernel-{api,defaults,unitycatalog}`
  and `io.delta:delta-storage` into `kerneljvm.io.delta.*` (`io.delta:delta-kernel-shaded-api`).

## Building

Requires JDK 17+ and Maven, with `io.delta:unified-kernel` available in your Maven repository:

```bash
(cd shaded-kernel && mvn install)
mvn test
```
