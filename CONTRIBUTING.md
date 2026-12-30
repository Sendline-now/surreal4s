# Contributing to surreal4s

Thanks for taking the time to contribute! This document covers how to build the project, run its
unit and integration tests, and where changes belong.

## Building

**JDK 25 (LTS) is required** to build the repository because `surreal4s-kyo` depends on Kyo, whose
macro classfiles target Java 25. Published bytecode targets Java 17 (`-java-output-version 17`), so
applications using `surreal4s-codec`, `surreal4s-core`, `surreal4s-cats` or `surreal4s-zio` run on
JDK 17+. `surreal4s-rapid` and `surreal4s-ox` need JDK 21, because both run on virtual threads.

The project uses Scala 3.9 LTS across published modules and compiles `it` on Scala 3.10 to verify
macro and inline expansion on the newest Scala 3 release.

```bash
sbt compile
sbt "testOnly *"
sbt "it/testOnly *"
sbt "scalafmtCheckAll; scalafmtSbtCheck; it/scalafmtCheckAll; benchmarks/scalafmtCheckAll; clientBenchmarks/scalafmtCheckAll"
```

sbt 2 takes multiple tasks in a single quoted string separated by `;`. Because sbt 2 caches `test`
runs, use `testOnly *` (or a specific suite name) to force a fresh run.

To run a single module's tests:

```bash
sbt "codec/testOnly *"
sbt "core/testOnly *"
sbt "cats/testOnly *"
```

## Project layout

| Path | What lives there |
| --- | --- |
| `codec` | Zero-dependency RFC 8949 + SurrealDB `cbor.2` wire codec, lossless 4.0 scalar/temporal types, `SurrealCodec` derivation, official vector tests |
| `core` | `Effect`, `StreamBridge`, `SurrealError`, WebSocket `cbor.2` transport, `sql"..."` interpolator, CRUD, typed graph DSL, transactions, sessions, live queries, `query_stream` |
| `runtime/cats` | `cats-effect` + `fs2` runtime (`Effect`, `StreamBridge`, `Streamable`, `SurrealClientResource`) |
| `runtime/zio` | `ZIO` + `ZStream` runtime |
| `runtime/kyo` | `Kyo` runtime |
| `runtime/rapid` | `Rapid` runtime |
| `runtime/ox` | `ox` runtime |
| `testkit` | `ScriptedTransport`, `RecordingObserver`, `FaultProxy`, and shared runtime law tests |
| `examples` | Compile-checked examples across all five runtimes |
| `benchmarks` | JMH benchmarks for `surreal4s-codec` |
| `benchmarks/client` | JMH benchmarks of the clients on a live server; a module of its own, because the official Java SDK is a download of 574 MB |
| `it` | Integration and fault-injection tests against real SurrealDB 4.x via Testcontainers (needs Docker) |

## Adding a new runtime backend

The effect and the stream come from [bridge4s](https://github.com/Sendline-now/bridge4s), so a new runtime starts there. Here it
needs an `XInstances` trait that extends the one of bridge4s and a `SurrealClientResource`. Run the checks of `RuntimeLaws`
from `testkit` in its tests.

## Code style

- Formatting is enforced by scalafmt (`.scalafmt.conf`) and verified in CI.
- Source files under `src/main` carry no inline comments or scaladoc; keep explanations in
  [DESIGN.md](DESIGN.md) and [README.md](README.md).
- `-Werror` and strict Scala 3 warnings (`-Wunused:all`, `-Wvalue-discard`, `-Wshadow:all`,
  `-Winfer-union`, `-Xcheck-macros`) are enabled across all modules.

## Releasing

1. In one pull request, set the version in `build.sbt` and in the install snippets, and add a section to
   [CHANGELOG.md](CHANGELOG.md).
2. After the merge, tag that commit on `main` with the version: `v` and the number, as in `v0.2.0`.
3. The [Release](.github/workflows/release.yml) workflow checks the tag, runs the tests again and then waits for a
   maintainer to approve the `maven-central` environment.
4. After the approval it signs the artifacts and publishes them to Maven Central. A published version cannot be
   replaced or deleted.

## Opening a pull request

- Keep PRs focused on one topic.
- Add tests for every behavioral change, including negative compile tests (`typeChecks`) for typed
  DSL changes.
- Verify formatting and `sbt "testOnly *"` before pushing.
