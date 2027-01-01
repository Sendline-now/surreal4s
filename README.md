<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="logos/surreal4s-dark.svg">
    <img src="logos/surreal4s-light.svg" alt="surreal4s" height="96">
  </picture>
</p>

# surreal4s

A pure-JVM `SurrealDB 4.x` client for `Scala 3`. It speaks the binary `cbor.2` WebSocket protocol on the JDK's own
HTTP client, checks graph traversals at compile time, and works with `cats-effect`, `ZIO`, `Kyo`, `rapid` or `ox`.

[![CI](https://github.com/sendline-now/surreal4s/actions/workflows/ci.yml/badge.svg)](https://github.com/sendline-now/surreal4s/actions/workflows/ci.yml)
[![Maven Central](https://img.shields.io/maven-central/v/now.sendline/surreal4s-core_3?color=blue)](https://central.sonatype.com/search?q=surreal4s)
[![Scala 3](https://img.shields.io/badge/Scala-3-blue)](https://www.scala-lang.org/)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://www.apache.org/licenses/LICENSE-2.0)

If surreal4s saves you time, a ⭐ on GitHub helps other Scala developers find it.

`surreal4s-codec` and `surreal4s-core` have no third-party runtime dependencies: no JNI, no Rust FFI, no Netty and
no JSON/CBOR dependency. The effect runtime is a separate module, brought in with one `given` import.

## What you get

* **Compiler-checked graph traversals.** `RecordId[A]`, `Table[A]` and `Edge[From, Data, To]` chain with one
  left-associative `->` operator, forward, `.reverse` or `.both`. A mismatched edge start, a wrong target table or a
  swapped `relate` fails at the offending hop without falling back to `Predef.ArrowAssoc`.
* **Domain models free of database IDs.** Vertices decode as `Record[A](id, value)` and edges as
  `EdgeRecord[From, Data, To](id, in, out, value)`. Payload-less edges built with `Edge.label[From, To]("made_by")`
  keep distinct singleton identity types (`Edge.Empty["made_by"]`).
* **Zero-dependency `cbor.2` codec.** `derives SurrealCodec` writes and reads CBOR directly for case classes (with
  default field values), `enum`s and `sealed trait` ADTs, with lossless support for SurrealDB 4.0 scalar, temporal,
  duration (`FiniteDuration` / `java.time.Duration`), range, file and geometry types, verified against the official
  `surrealdb-protocol` test vectors. Nothing derives without being asked.
* **Five runtimes, one API.** `cats-effect` with `fs2`, `ZIO`, `Kyo`, `rapid` and `ox`. You get your runtime's own effect and
  stream types, and every database call stays the same across all five.
* **Parameterized SurrealQL.** `sql"..."` binds `Table[A]` as Tag 7, `RecordId[A]` as Tag 8, `Field[E, A]` as an
  escaped identifier, `Predicate[E]` as flattened conditions and `String` always as a CBOR parameter. `SqlGuard` rejects
  placeholders inside string literals or comments.
* **Explicit, generation-pinned transactions and isolated sessions.** `client.transaction(options) { tx => ... }` passes
  an explicit `SurrealTransaction[F, S]` (extending `SurrealOps[F, S]`) so repository helpers taking `SurrealOps` never
  silently escape a transaction. `SurrealTransaction` omits `run`, nested `transaction` and `live` at compile time, pins
  every call to the `begin` socket generation, rolls back on body error or cancellation (running `commit` uncancelably
  once the body finishes), and keeps `TransactionConflict` retry opt-in. `use`, `signin`, `signup`, `authenticate`,
  `invalidate`, `set`, `unset` and `reset` exist only on `SurrealSession`, never on the shared root client.
* **Honest streaming and live queries.** `.stream` buffers a full `query` reply safely; `TableRead.pagedStream` reads
  large tables lazily with true keyset backpressure; `.provisionalStream` streams over `query_stream` with
  `SurrealError.StreamRetracted` on late failure and `query_cancel` on early stop. `client.live` buffers pre-registration
  notifications while an open is in flight, emits `LiveEvent.DecodeFailed` without killing the stream on an unreadable
  record, emits `LiveEvent.ResumedAfterGap` across reconnects and `LiveEvent.Killed` on server termination, and fails
  with `SurrealError.LiveQueryFailed` on `ERROR`.
* **Structured errors and honest disconnect semantics.** Server failures are classified strictly from wire `kind` and
  `details.kind`. Client failures separate `SurrealError.NotSent` (safe to retry), `SurrealError.RequestTimedOut`
  (client timed out; server may still finish) and `SurrealError.OutcomeUnknown` (socket dropped after send — never
  replayed silently). Oversized replies, oversized outbound writes and slow stream consumers fail only the offending
  request or stream.

## Quick start

Add a runtime module. This example uses `cats-effect`:

```scala
libraryDependencies ++= Seq(
  "now.sendline" %% "surreal4s-cats"    % "1.1.0", // or surreal4s-zio, surreal4s-kyo, surreal4s-rapid, surreal4s-ox
  "now.sendline" %% "surreal4s-testkit" % "1.1.0" % Test, // optional: ScriptedTransport and FaultProxy
)
```

Start a throwaway SurrealDB 4.x on `localhost:8000`:

```bash
docker run --rm -p 127.0.0.1:8000:8000 surrealdb/surrealdb:v4.1.6 start --user root --pass root memory
```

A complete application. It uses the `main` namespace and `main` database that a new server already has:

```scala
import cats.effect.{IO, IOApp}

import surreal4s.*
import surreal4s.runtime.cats.SurrealClientResource
import surreal4s.codec.SurrealCodec

import surreal4s.runtime.cats.CatsInstances.given

final case class Rider(name: String, country: String) derives SurrealCodec
final case class Machine(model: String, cc: Int) derives SurrealCodec
final case class Brand(name: String, country: String) derives SurrealCodec
final case class Rode(season: Int) derives SurrealCodec

object Main extends IOApp.Simple:
  val riders   = Table[Rider]("rider")
  val machines = Table[Machine]("machine")
  val brands   = Table[Brand]("brand")

  val rode   = Edge[Rider, Rode, Machine]("rode")
  val madeBy = Edge.label[Machine, Brand]("made_by")

  def run: IO[Unit] =
    val settings = ClientSettings
      .of("ws://localhost:8000/ns/main/db/main/rpc")
      .withRootAuth("root", "root")

    SurrealClientResource[IO](settings).use { client =>
      for
        jett  <- client.create(riders.id("jett"), Rider("Jett Lawrence", "AU"))
        crf   <- client.create(machines.id("crf450"), Machine("CRF450R", 450))
        honda <- client.create(brands.id("honda"), Brand("Honda", "JP"))
        _     <- client.relate(jett.id, rode, crf.id, Rode(season = 2026))
        _     <- client.relate(crf.id, madeBy, honda.id)
        makes <- client.select(jett.id -> rode.where(_.season === 2026) -> machines -> madeBy -> brands).all
        back  <- client.select((honda.id -> madeBy.reverse -> machines -> rode.reverse -> riders).distinct).all
        _     <- IO.println((makes, back))
      yield ()
    }
```

`surreal4s` needs Scala 3.9 or newer, JDK 17 or newer (JDK 21 for `surreal4s-rapid` and `surreal4s-ox`, JDK 25 for `surreal4s-kyo`), and SurrealDB 4.x (verified at
handshake). [Getting started](docs/getting-started.md) explains each line and shows the same program on `ZIO`, `Kyo`,
`rapid` and `ox`.

## A short tour

The snippets below continue the quick start: `client` is `SurrealClient[IO, CatsStream[IO]]`, and `riders`, `machines`,
`brands`, `rode` and `madeBy` are the tables and edges defined above.

### Graph traversals

```scala
val jett  = riders.id("jett")
val honda = brands.id("honda")

client.select(jett -> rode -> machines).all                                                        // preserves duplicates
client.select((jett -> rode -> machines).distinct).all                                             // server-side array::distinct
client.select(jett -> rode.where(_.season === 2026) -> machines -> madeBy -> brands).all           // IO[Vector[Record[Brand]]]
client.select(jett -> rode).all                                                                    // IO[Vector[EdgeRecord[Rider, Rode, Machine]]]
client.select((honda -> madeBy.reverse -> machines -> rode.reverse -> riders).distinct).all        // reverse chain with ->
client.select(riders.where(_.country === "AU") -> rode -> machines).all                            // table-rooted traversal
```

More in [Graph traversals](docs/graph.md).

### Tables, filters and updates

```scala
val name = riders.field(_.name) // Field[Rider, String]
val cc   = machines.field(_.cc) // Field[Machine, Int]

client.select(riders).where(_.country === "AU").orderBy(name.asc).limit(10).all // IO[Vector[Record[Rider]]]
client.patch(machines.id("crf450"), cc.inc(1))                                  // IO[Option[Record[Machine]]]
client.delete(riders.id("jett"))                                                // IO[Option[Record[Rider]]]
```

More in [Tables and updates](docs/tables-and-updates.md).

### Parameterized SurrealQL

```scala
import surreal4s.sql.*
import surreal4s.codec.SurrealDecoder

final case class CountryCount(country: String, total: Long) derives SurrealDecoder

val country = "AU"
client
  .query[CountryCount](sql"SELECT country, count() AS total FROM $riders WHERE country = $country GROUP BY country")
  .stream // fs2.Stream[IO, CountryCount]

client.run[Long]("string::len", SurrealValue.Str("surreal4s")) // IO[Long]
```

More in [Parameterized SurrealQL](docs/sql.md).

### Transactions and isolated sessions

```scala
val retry = TransactionOptions.default.withRetryPolicy(RetryPolicy.default)

client.transaction(retry) { tx =>
  for
    r <- tx.create(riders.id("hunter"), Rider("Hunter Lawrence", "AU"))
    _ <- tx.relate(r.id, rode, machines.id("crf450"), Rode(season = 2026))
  yield r
}

client.withSession() { session =>
  for
    _   <- session.signin(Auth.Root("root", "root"))
    _   <- session.use(Some("app"), Some("staging"))
    _   <- session.set("season", 2026)
    res <- session.select(riders).all
  yield res
}
```

More in [Transactions and sessions](docs/transactions-and-sessions.md).

### Streaming and live queries

```scala
client.select(machines).stream                // buffered query reply, safe default
client.select(machines).pagedStream(1000)     // lazy keyset pagination on id ASC with real backpressure
client.select(machines).provisionalStream     // streaming query_stream, fails with StreamRetracted on late error
client.live(machines).stream                  // fs2.Stream[IO, LiveEvent[Machine]]
```

More in [Streaming and live queries](docs/streaming-and-live.md).

### Tests without a server

`surreal4s-testkit` lets unit tests script RPC replies, query streams, live notifications and disconnects without a
running server:

```scala
import surreal4s.testkit.{RecordingObserver, ScriptedTransport}

val transport = new ScriptedTransport()
val observer  = new RecordingObserver[IO]()
val client    = transport.client[IO, CatsStream[IO]](observer = Some(observer))
```

More in [Testing](docs/testing.md).

## Choose a runtime

| Module | Effect | Stream | Import |
| --- | --- | --- | --- |
| `surreal4s-cats` | any `F` with `cats.effect.kernel.Async` | `fs2.Stream` | `surreal4s.runtime.cats.CatsInstances.given` |
| `surreal4s-zio` | `zio.Task` | `zio.stream.ZStream` | `surreal4s.runtime.zio.ZioInstances.given` |
| `surreal4s-kyo` | `A < (Async & Abort[Throwable])` | `kyo.Stream` | `surreal4s.runtime.kyo.KyoInstances.given` |
| `surreal4s-rapid` | `rapid.Task` | `rapid.Stream` | `surreal4s.runtime.rapid.RapidInstances.given` |
| `surreal4s-ox` | `Direct[A]`, which is `Ox ?=> A` | `ox.flow.Flow` | `surreal4s.runtime.ox.OxInstances.given` |

To change runtime, swap the module and the import. The database calls stay the same. Acquiring the client follows each
runtime's own resource idiom. See [Runtimes](docs/runtimes.md).

## Documentation

| Guide | What it covers |
| --- | --- |
| [Getting started](docs/getting-started.md) | installing, the quick start line by line, packages, other runtimes |
| [Coming from the Java SDK](docs/coming-from-surrealdb-java.md) | both programs side by side, the move in steps, stored dates, calls old and new, what behaves differently |
| [Connecting](docs/connecting.md) | `ClientSettings`, scoped URLs, auth providers, JWT renewal, TLS, reconnects, health checks, `Observer` |
| [Graph traversals](docs/graph.md) | `Edge`, `Edge.label`, `->`, `.reverse`, `.both`, `.where`, `.distinct`, `relate`, compile-time checks |
| [Tables and updates](docs/tables-and-updates.md) | CRUD, `Field`, `Predicate`, `TableRead`, `Sort`, `Update`, missing-table behaviour |
| [Parameterized SurrealQL](docs/sql.md) | `sql"..."`, parameter binding, `SqlGuard`, `Sql.unsafeRaw`, `queryRaw`, `client.run` |
| [Transactions and sessions](docs/transactions-and-sessions.md) | `transaction`, generation pinning, cancellation, retries, `withSession` isolation |
| [Streaming and live queries](docs/streaming-and-live.md) | `.stream`, `.provisionalStream`, `StreamRetracted`, `live`, `diffStream`, `ResumedAfterGap`, `SlowConsumer` |
| [CBOR codecs](docs/codecs.md) | `SurrealCodec` derivation, SurrealDB 4.0 types, `Option` vs `Nullable`, `FieldNaming`, custom codecs |
| [Runtimes](docs/runtimes.md) | the five runtimes, `SurrealClientResource`, runtime differences, writing a runtime of your own |
| [Errors](docs/errors.md) | `SurrealError` hierarchy, `NotSent` vs `OutcomeUnknown`, isolated limits, `DecodingError`, safe logging |
| [Testing](docs/testing.md) | `ScriptedTransport`, `RecordingObserver`, `FaultProxy`, `RuntimeLaws`, running `it/` |

Runnable applications for all five runtimes are in [examples/](examples/src/main/scala/surreal4s/examples), alongside
[`ReadmeSnippets.scala`](examples/src/main/scala/surreal4s/examples/ReadmeSnippets.scala), which compiles the snippets
shown across this README and the guides. Other documents: [CHANGELOG.md](CHANGELOG.md),
[COMPATIBILITY.md](COMPATIBILITY.md), [DESIGN.md](DESIGN.md), [BENCHMARKS.md](BENCHMARKS.md) and [ROADMAP.md](ROADMAP.md).

## Modules

Published for `Scala 3.9 LTS` under `now.sendline`:

```scala
"now.sendline" %% "surreal4s-<module>" % "1.1.0"
```

| | Module | External runtime deps | Notes |
| --- | --- | --- | --- |
| codec | `surreal4s-codec` | none | RFC 8949 + `cbor.2` reader/writer, lossless 4.0 types, `RecordId`/`Record`/`EdgeRecord`, explicit `SurrealCodec` derivation |
| core | `surreal4s-core` | none | `SurrealClient`, `SurrealSession`, `SurrealTransaction`, graph DSL, `sql"..."`, `Read`, `LiveRead`, `SurrealError`, JDK `WebSocket` transport |
| runtime | `surreal4s-cats` | `cats-effect`, `fs2-core` | `CatsInstances`, `SurrealClientResource` |
| | `surreal4s-zio` | `zio`, `zio-streams` | `ZioInstances`, `SurrealClientResource` |
| | `surreal4s-kyo` | `kyo-core` | `KyoInstances`, `SurrealClientResource` (JDK 25+) |
| | `surreal4s-rapid` | `rapid-core` | `RapidInstances`, `SurrealClientResource` (JDK 21+) |
| | `surreal4s-ox` | `ox` | `OxInstances`, `SurrealClientResource` (JDK 21+) |
| testkit | `surreal4s-testkit` | none | `ScriptedTransport`, `RecordingObserver`, `FaultProxy`, `RuntimeLaws` |

```mermaid
flowchart LR
    app["your application"] --> core
    app --> RT

    subgraph core["surreal4s-core"]
        CL["SurrealClient · SurrealSession · SurrealTransaction"]
        GR["Table · Edge · GraphPath · sql&quot;...&quot;"]
        WS["WebSocketTransport (cbor.2)"]
    end

    core --> codec["surreal4s-codec<br/>CborReader · CborWriter · SurrealCodec"]
    RT["runtime<br/>cats-effect · ZIO · Kyo · rapid · ox"] -->|given Effect, StreamBridge| core
    TK["surreal4s-testkit<br/>ScriptedTransport · FaultProxy"] --> core
```

**Scala.** Every published module is built with `Scala 3.9 LTS` and verified against a downstream integration suite
compiled on `Scala 3.10.1`.

**Java.** Published class files target Java 17, so every module runs on JDK 17 or newer, with these exceptions:
`surreal4s-rapid` and `surreal4s-ox` need JDK 21, because both run on virtual threads, and `surreal4s-kyo` needs JDK 25, because kyo
ships Java 25 class files. Building the whole repository needs JDK 25.

**SurrealDB.** Targets **SurrealDB 4.x** only. The client negotiates the `cbor.2` WebSocket subprotocol and checks the
server's `version` RPC during handshake; non-4.x servers are refused with `SurrealError.UnsupportedServerVersion`. The
integration and fault-injection suites run against `surrealdb/surrealdb:v4.1.6`.

## Compatibility

Binary compatibility is checked by [MiMa](https://github.com/lightbend/mima) on every build, with `0.2.0` as the first
baseline (`versionScheme := "semver-spec"`). `surreal4s-kyo` sits outside the binary-compatibility promise while
kyo is on a release candidate.

The full policy and Scala/Java/SurrealDB rules are in **[COMPATIBILITY.md](COMPATIBILITY.md)**. Changes per release are
in **[CHANGELOG.md](CHANGELOG.md)**. What is deliberately left out is in **[ROADMAP.md](ROADMAP.md)**.

## Benchmarks

On cats-effect, with SurrealDB on the same machine:

| Operation | `surreal4s` | Official Java SDK |
| --- | ---: | ---: |
| Read 1,000 records | **8.4 ms** | 65.6 ms |
| Follow 20 graph edges | **0.77 ms** | 2.04 ms |
| Insert 100 records | **4.2 ms** | 13.2 ms |
| Read one record by id | **0.26 ms** | 0.32 ms |

The other operations, the runtimes, the codec next to `borer` and how it was measured are in
[BENCHMARKS.md](BENCHMARKS.md).

## Design notes

Five decisions shape the library:

* **Pure JVM over `cbor.2` WebSockets.** No JNI or native binary packaging; one `java.net.http.WebSocket` connection
  carries multiplexed RPCs, `query_stream`, isolated sessions and live queries.
* **No silent auto-derivation and no silent `ArrowAssoc` fallback.** Missing codecs and invalid graph hops fail at the
  point you wrote them.
* **Honest write and stream outcomes.** Disconnects separate `NotSent` from `OutcomeUnknown`; `provisionalStream`
  surfaces `StreamRetracted` instead of hiding a late transaction failure; missing tables raise `NotFound`.
* **Session mutation off the root client.** Putting `use`, `signin` and `set` only on `SurrealSession` prevents one
  fiber from mutating namespace, credentials or variables under another fiber sharing the socket.
* **Explicit `TransactionConflict` retries.** Retrying a transaction block is opt-in via `RetryPolicy` because the
  caller controls whether the body has non-database side effects.

The trade-offs and rejected alternatives are recorded in **[DESIGN.md](DESIGN.md)**.

## How it compares

* **[surrealdb.java](https://github.com/surrealdb/surrealdb.java)** is the official Java SDK. It wraps the Rust SDK
  over JNI, supports embedded engines (`memory`, `surrealkv`), and exposes a blocking Java API. If you need
  an embedded engine in-process or Java/Scala 2 support, use it. `surreal4s` is pure JVM over WebSocket `cbor.2`,
  Scala 3 only, with compiler-checked graph paths, non-blocking effect runtimes and zero native libraries.
  [Coming from the Java SDK](docs/coming-from-surrealdb-java.md) has both side by side.
* **A hand-rolled WebSocket + JSON client** skips the binary `cbor.2` types (`RecordId`, `Table`, `Datetime`,
  `Decimal`, `Duration`, `Geometry`, `FileRef`, `u64`), leaves SQL parameterization and escaping to string discipline,
  and has to rebuild session restoration, live-query pre-registration buffering, `query_stream` retraction and
  generation-pinned transaction cancellation from scratch.

## Adopters

Using surreal4s in production? Open a pull request adding your company here.

## Contributing

Bug reports and PRs are welcome. See [CONTRIBUTING.md](CONTRIBUTING.md) for how to build the project, run its unit and
integration tests, and where to make changes for common kinds of contributions. This project follows the
[Contributor Covenant](CODE_OF_CONDUCT.md); please report security issues per [SECURITY.md](SECURITY.md) rather than
in a public issue.

## License

Apache 2.0 — see [LICENSE](LICENSE).
