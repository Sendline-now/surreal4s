# Changelog

[← back to the README](README.md)

Notable changes per release. Binary compatibility rules and upgrade notes are in
[COMPATIBILITY.md](COMPATIBILITY.md); what is deliberately left out is in [ROADMAP.md](ROADMAP.md).

## Unreleased

### Changed

- ZIO 2.2.0. The live tests run on SurrealDB 4.1.6.

## 1.1.0

Binary compatible with `1.0.0`.

### Added

- **`surreal4s-ox`, a fifth runtime.** On [ox](https://ox.softwaremill.com) a call inside a `supervised` scope returns its
  result, and `stream` is an `ox.flow.Flow`. Needs JDK 21. See [Runtimes](docs/runtimes.md#acquiring-the-client).

## 1.0.0

The first stable release. Breaks now wait for the next major version. Not binary compatible with `0.2.x`: recompile. See
[Upgrading from 0.2.x to 1.0.0](COMPATIBILITY.md#upgrading-from-02x-to-100).

### Changed

- The effects and streams of all runtimes come from [bridge4s](https://github.com/Sendline-now/bridge4s) `1.0.0`. `surreal4s.Effect` is `bridge4s.AsyncEffect`, and
  `Streamable` and `StreamBridge` are those of bridge4s.

### Dependencies

- cats-effect 3.7.2, bridge4s 1.0.0. The build uses sbt 2.1.4.

## 0.2.2

Binary compatible with 0.2.0 and 0.2.1. The wire format, the API and the errors are the same.

### Dependencies

- ZIO 2.1.28. The build uses sbt 2.1.3.

## 0.2.1

Binary compatible with 0.2.0. The wire format, the API and the errors are the same.

### Changed

- The CBOR codec reads a record 2.6 times as fast as 0.2.0, with a third of the memory, and writes it 1.7 times as
  fast. A case class decoder compares field names as bytes, learns the order the server sends them in, builds a
  path only for an error and reads integers and floats directly. Lists are built as lists.

## 0.2.0

The runtime packages have new names. Nothing else changed since 0.1.0; the module names are the same.

### Changed

- **Breaking:** `surreal4s.cats`, `surreal4s.zio`, `surreal4s.kyo` and `surreal4s.rapid` are now
  `surreal4s.runtime.cats`, `surreal4s.runtime.zio`, `surreal4s.runtime.kyo` and `surreal4s.runtime.rapid`. With the
  old names, `import surreal4s.*` brought in a package called `cats` that hid the `cats` library itself. See
  [Upgrading from 0.1.0 to 0.2.0](COMPATIBILITY.md#upgrading-from-010-to-020).

## 0.1.0

First public release: `surreal4s` for SurrealDB 4.x on Scala 3.9 LTS.

### Added

- **`surreal4s-codec`** (zero external runtime dependencies):
  - Direct RFC 8949 + SurrealDB `cbor.2` binary reader and writer (with recursion depth cap, strict UTF-16 surrogate
    rejection, overflow-safe length bounds, and direct `writeRawCbor`), verified against the 298 official
    `surrealdb-protocol` test vectors, with byte-exact encoding of every canonical one.
  - Lossless SurrealDB 4.0 scalar, temporal, duration (`SurrealDuration`, `FiniteDuration`, `java.time.Duration`),
    range, file and geometry types (`U8`, `U16`, `U32`, `U64`, `F16`, `SurrealDecimal`, `SurrealBigDecimal`, `BigInt`,
    `SurrealDate`, `SurrealTime`, `SurrealTimestamp`, `SurrealInterval`, `SurrealRegex`, `FileRef`, `Geometry`, `Bound`,
    `SurrealRange`, `Nullable`), strict `Float` narrowing checks, and lossless `Double` widening from integers/decimals.
  - `RecordId[A]` (carrying optional table `FieldNaming` without affecting equality), `RecordKey` (order-independent
    `Obj`), `RecordRange[A]`, `Record[A]`, `EdgeRecord[From, Data, To]` and `RecordArrow[A, -Step]`.
  - Explicit `Mirror.Of` derivation for `SurrealEncoder`, `SurrealDecoder` and `SurrealCodec` covering case classes
    (including default parameter values), `enum`s and `sealed trait` ADTs (including recursive ADTs), with `FieldNaming`,
    exact `FieldPath` diagnostics on `DecodingError`, pre-scan BigDecimal DoS guards, and top-level CBOR `"id"` prefix
    extraction for oversized messages.
- **`surreal4s-core`** (zero external runtime dependencies):
  - Compiler-checked graph traversal DSL (`Table`, `TableQuery`, `RecordIds`, `Edge`, `Edge.label` with singleton
    `Edge.Empty[Name]`, `EdgeStep` with `.reverse`/`.both`/`.where` in any order, `EdgePath`, `GraphPath` with
    `.distinct`/`.orderBy`/`.limit`/`.start`) backed by `EdgeMatches`, `TargetMatches`, `SymmetricEdge`, `RecordArrow`,
    `NodeArrow` and `EdgeArrow` so invalid hops never fall back to `Predef.ArrowAssoc`.
  - Typed `Field`, `Predicate` (including bare booleans, string comparisons and `equalTo`/`notEqualTo`), `Sort`,
    `Update`, and reserved `id`/`in`/`out` model field validation on `Table` and `Edge`.
  - Parameterized `sql"..."` macro interpolator (binding `Table`, `RecordId`, `RecordRange`, `Field`, `Predicate`,
    `Identifier`, and direct single-pass CBOR parameters) with `SqlGuard` and explicit `Sql.unsafeRaw` escape hatch.
  - Explicit, generation-pinned `client.transaction(options) { tx => ... }` passing `SurrealTransaction[F, S]`
    (extending `SurrealOps[F, S]`, omitting `run`, nested `transaction` and `live`), uncancelable `commit` once body
    completes, rollback on error or body cancellation, and opt-in `RetryPolicy` on `TransactionConflict`.
  - Isolated `SurrealSession` (`client.withSession(clone = ...)`) owning `use`, `signin`, `signup`, `authenticate`,
    `invalidate`, `set`, `unset` and `reset`, with guaranteed `detach`, proactive session token renewal and isolated
    reconnect restoration.
  - `Read` (`.all`, `.one`, `.option`, `.first`, `.value`, `.stream`, `.provisionalStream` over `query_stream` emitting
    the final statement with `StreamRetracted`, secondary-error deferral and `query_cancel`), `TableRead.pagedStream`
    keyset pagination with real backpressure, and `LiveRead` (`.stream` and `.diffStream` with bounded in-flight
    pre-registration buffering, `LiveEvent.DecodeFailed` resilience, `ResumedAfterGap`, `Killed`, `LiveQueryFailed` on
    `ERROR` and `kill` on early stop).
  - Pure-JVM `java.net.http.WebSocket` `cbor.2` transport with iterative single-writer serialization (`NotSent`,
    `RequestTimedOut` vs `OutcomeUnknown`), isolated inbound `MessageTooLarge`, outbound `maxMessageBytes` guards and
    `SlowConsumer`, proactive root and session JWT renewal, live `Observer` event delivery (`Connected`, `Disconnected`,
    `Reconnecting`, `LiveGap`, `TokenRefreshed`), and 4.x handshake enforcement.
- **Effect runtimes**: `surreal4s-cats` (`cats-effect` + `fs2`), `surreal4s-zio` (`ZIO` + `ZStream`), `surreal4s-kyo`
  (`Kyo` + `kyo.Stream`, JDK 25+, including `withAuthProvider`) and `surreal4s-rapid` (`rapid.Task` + `rapid.Stream`),
  all verified against shared granular `RuntimeLaws`.
- **`surreal4s-testkit`**: external-package-safe `ScriptedTransport`, `RecordedRequest`, `RecordedSession`,
  `ScriptedStreamFrame`, `ScriptedStreamSink`, `ScriptedLiveFrame`, `RecordingObserver`, `FaultProxy` and
  `RuntimeLaws`.
- **Examples, benchmarks and integration suite**: runnable examples for all four runtimes, compiled `ReadmeSnippets`,
  `ReadmeReferencesSpec`, serverless `TransportSpec`, JMH `CborCodecBenchmark` against `borer-core`, and a Scala 3.10.1
  integration and fault-injection suite against SurrealDB 4.0.2.
