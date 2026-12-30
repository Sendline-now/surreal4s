# Compatibility

[← back to the README](README.md)

What the artifacts promise, which Scala, Java and SurrealDB versions are supported, and what to check when upgrading.

* [What the artifacts promise](#what-the-artifacts-promise)
* [Scala versions](#scala-versions)
* [Java versions](#java-versions)
* [SurrealDB versions](#surrealdb-versions)
* [Upgrading from 0.2.x to 1.0.0](#upgrading-from-02x-to-100)
* [Upgrading from 0.1.0 to 0.2.0](#upgrading-from-010-to-020)
* [Release history](#release-history)

## What the artifacts promise

* `versionScheme := "semver-spec"` describes the contract of published artifacts.
* Binary compatibility is checked by [MiMa](https://github.com/lightbend/mima) on every CI build
  (`mimaReportBinaryIssues`). `1.0.0` is the baseline. A break waits for the next major release.
* Deprecations get at least one minor release before removal.
* **`surreal4s-kyo` sits outside the binary-compatibility promise** while `kyo` itself is on a release candidate
  (`1.0.0-RC7`).

## Scala versions

* Every published module is compiled with **`Scala 3.9 LTS`** (`3.9.0`).
* Scala 3 TASTy is backward compatible but not forward compatible: a project on `Scala 3.9` or any newer `3.x` compiler
  (for example `3.10`) can consume `surreal4s`, whereas `Scala 3.3 LTS` cannot.
* The `it/` integration suite compiles on **`Scala 3.10.1`** against the library artifacts built on `3.9.0`, so
  macros, inline methods and extension/operator resolution (such as `RecordId.->` alongside `Predef.ArrowAssoc`) are
  verified on newer compilers automatically.
* Scala 2 is not supported.

## Java versions

* Published bytecode targets **Java 17** (`-java-output-version 17`), and CI also runs the test suites on
  **JDK 17** and **JDK 21**, for every module that supports them.
* `surreal4s-codec`, `surreal4s-core`, `surreal4s-cats`, `surreal4s-zio` and `surreal4s-testkit` run on
  **JDK 17 or newer**.
* **`surreal4s-rapid` and `surreal4s-ox` require JDK 21**, because both run on virtual threads.
* **`surreal4s-kyo` requires JDK 25** at runtime as well as at compile time, because `kyo 1.0.0-RC7` publishes Java 25
  class files (version 69).
* Building the whole multi-module repository from source requires **JDK 25**.

## SurrealDB versions

* `surreal4s` targets **SurrealDB 4.x** exclusively.
* During WebSocket handshake the transport requires the `cbor.2` subprotocol (failing otherwise with
  `SurrealError.UnsupportedSubprotocol`) and checks the `version` RPC (failing on non-4.x servers with
  `SurrealError.UnsupportedServerVersion`).
* SurrealDB 2.x and 3.x are not supported; the wire protocol (`cbor.2`), structured error envelope, `query_stream`,
  interactive `txn` UUIDs and server-side sessions changed fundamentally in 4.0.
* SurrealDB 4.0 does not auto-create missing namespaces or databases on write, and returns `NotFound` when selecting
  from a table that has never been defined or written to. `surreal4s` surfaces those responses as
  `SurrealError.NotFound` rather than masking them.

## Upgrading from 0.2.x to 1.0.0

Recompile. Code that calls the client needs no edit, and the imports of the instances are the same.

* `surreal4s.Effect` is now `bridge4s.AsyncEffect`, from the new dependency [bridge4s](https://github.com/Sendline-now/bridge4s). `fromFuture` is
  `fromCompletableFuture`, and an instance of your own has more members to implement.
* `StreamBridge.fromVector` is gone. Use `unfoldChunks`.

## Upgrading from 0.1.0 to 0.2.0

Change the imports of the runtime you use. Nothing else changed, and the module names are the same.

| 0.1.0 | 0.2.0 |
| --- | --- |
| `surreal4s.cats` | `surreal4s.runtime.cats` |
| `surreal4s.zio` | `surreal4s.runtime.zio` |
| `surreal4s.kyo` | `surreal4s.runtime.kyo` |
| `surreal4s.rapid` | `surreal4s.runtime.rapid` |

## Release history

* `1.0.0` — the first stable release; the runtimes come from bridge4s.
* `0.2.1` — a faster CBOR codec, binary compatible with 0.2.0.
* `0.2.0` — the runtime packages moved under `surreal4s.runtime`.
* `0.1.0` — initial release for SurrealDB 4.x on Scala 3.9 LTS.
