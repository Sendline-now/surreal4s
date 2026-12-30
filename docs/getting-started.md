# Getting started

[← back to the README](../README.md) · [all guides](README.md)

This guide installs `surreal4s`, walks through the quick start line by line, lists where public types live, and shows
how to switch runtimes.

* [Install](#install)
* [The quick start, line by line](#the-quick-start-line-by-line)
* [The client, session and transaction handles](#the-client-session-and-transaction-handles)
* [Where things live](#where-things-live)
* [Another runtime](#another-runtime)
* [Examples that compile](#examples-that-compile)

## Install

Pick one runtime module:

```scala
libraryDependencies ++= Seq(
  "now.sendline" %% "surreal4s-cats"    % "1.1.0", // or surreal4s-zio, surreal4s-kyo, surreal4s-rapid, surreal4s-ox
  "now.sendline" %% "surreal4s-testkit" % "1.1.0" % Test, // optional: ScriptedTransport, FaultProxy
)
```

Every runtime module brings `surreal4s-core`, and `surreal4s-core` brings `surreal4s-codec`. Neither core nor codec
pulls in third-party runtime jars. The [module table](../README.md#modules) lists every artifact.

Requirements:

* **Scala 3.9 or newer** (`3.9 LTS`, verified on `3.10.1` in `it/`).
* **JDK 17 or newer**. `surreal4s-rapid` and `surreal4s-ox` require **JDK 21**, because both run on virtual threads, and
  `surreal4s-kyo` requires **JDK 25**, because kyo publishes Java 25 class files.
* **SurrealDB 4.x** (checked during handshake via `cbor.2` subprotocol negotiation and the `version` RPC).

## The quick start, line by line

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

What each part does:

* `import surreal4s.runtime.cats.CatsInstances.given` selects the runtime. It brings `Effect[F]`, `StreamBridge[F, S]` and
  `Streamable[S, A]` into scope.
* `derives SurrealCodec` explicitly derives CBOR encoding and decoding for each case class. Nothing derives silently.
* `Table[Rider]("rider")` binds the table name `"rider"` to the model `Rider`. `riders.id("jett")` constructs a typed
  `RecordId[Rider]` without putting a database ID field inside `Rider`.
* `Edge[Rider, Rode, Machine]("rode")` describes a directed relation with payload `Rode`.
  `Edge.label[Machine, Brand]("made_by")` describes a payload-less relation whose identity type is
  `Edge.Empty["made_by"]`, distinct from any other label name.
* `ClientSettings.of("ws://localhost:8000/ns/main/db/main/rpc")` uses SurrealDB 4.0's URL-scoped endpoint. In SurrealDB
  4.0 the namespace and database must already exist (`DEFINE NAMESPACE ...; DEFINE DATABASE ...;`, or use the default
  `main` / `main`).
* `SurrealClientResource[IO](settings)` opens the WebSocket, verifies `cbor.2` and SurrealDB 4.x, signs in, and closes
  the socket when `.use` exits.
* `client.create` returns `Record[A](id, value)`; `client.relate` returns `EdgeRecord[From, Data, To](id, in, out, value)`.
* `jett.id -> rode.where(_.season === 2026) -> machines -> madeBy -> brands` compiles to a parameterized SurrealQL
  traversal and checks every edge start, predicate field, predicate value type and target table at compile time.

## The client, session and transaction handles

`SurrealOps[F, S]` holds all read, write, graph, SQL and `info` operations. Three handles build on it:

* **`SurrealTransaction[F, S]`** (acquired inside `client.transaction(options) { tx => ... }`) extends `SurrealOps[F, S]`
  directly and adds `id` and `isActive`. It intentionally omits `run`, nested `transaction` and `live`. Write
  repositories against `SurrealOps[F, S]` so they work identically with `client`, `session` or `tx`.
* **`SurrealConnectionOps[F, S]`** extends `SurrealOps[F, S]` with `run`, `transaction`, `live` and `liveQuery`.
* **`SurrealClient[F, S]`** extends `SurrealConnectionOps[F, S]` and adds `settings`, `version`, `ping`, `pingOrRaise`,
  `withSession` and `close`. It has no `use`, `signin`, `set` or `reset` methods, so shared application code cannot
  mutate the root connection's scope or credentials under sibling fibers.
* **`SurrealSession[F, S]`** (acquired inside `client.withSession(clone = ...)`) extends `SurrealConnectionOps[F, S]`
  and adds `sessionId`, `use`, `signin`, `signup`, `authenticate`, `invalidate`, `set`, `unset` and `reset`, and always
  sends `detach` on exit.

## Where things live

| Package | What is in it |
| --- | --- |
| `surreal4s` | `SurrealClient`, `SurrealSession`, `SurrealConnectionOps`, `SurrealTransaction`, `SurrealOps`, `ClientSettings`, `Auth`, `Tokens`, `ReconnectPolicy`, `RetryPolicy`, `StreamBufferOptions`, `QueryOptions`, `Table`, `TableQuery`, `RecordIds`, `Edge`, `EdgeStep`, `EdgePath`, `GraphPath`, `NodeArrow`, `EdgeArrow`, `Field`, `FieldRef`, `Predicate`, `Sort`, `Update`, `Read`, `TableRead`, `StatementResult`, `LiveRead`, `LiveEvent`, `LiveDiffEvent`, `TransactionOptions`, `Isolation`, `ReadOnlyOptions`, `Observer`, `ObserverEvent`, `SurrealError`, `Effect`, `StreamBridge`, `Streamable`, `RecordId`, `RecordKey`, `RecordRange`, `Record`, `EdgeRecord`, `RecordArrow`, `SurrealValue`, lossless 4.0 scalar/temporal/geo types |
| `surreal4s.sql` | `sql"..."` interpolator, `Sql`, `Identifier` |
| `surreal4s.codec` | `SurrealEncoder`, `SurrealDecoder`, `SurrealCodec`, `CborCodec`, `CborReader`, `CborWriter`, `FieldNaming`, `DecodingError`, `FieldPath`, `PathSegment` |
| `surreal4s.runtime.cats`, `surreal4s.runtime.zio`, `surreal4s.runtime.kyo`, `surreal4s.runtime.rapid`, `surreal4s.runtime.ox` | `SurrealClientResource`, stream/effect aliases (`CatsStream`, `ZioStream`, `KIO`, `KStream`, `RapidStream`, `Direct`, `DirectFlow`), and `<Runtime>Instances.given` |
| `surreal4s.testkit` | `ScriptedTransport`, `RecordedRequest`, `RecordedSession`, `ScriptedStreamFrame`, `ScriptedStreamSink`, `ScriptedLiveFrame`, `RecordingObserver`, `FaultProxy`, `RuntimeLaws` |

## Another runtime

Swap `surreal4s-cats` for `surreal4s-zio`, `surreal4s-kyo`, `surreal4s-rapid` or `surreal4s-ox` and import the matching `given`s:

* `cats`: `SurrealClientResource[IO](settings).use { client => ... }` (`cats.effect.Resource`)
* `zio`: `ZIO.scoped { for client <- SurrealClientResource(settings); ... yield () }` (`ZIO[Scope, Throwable, ...]`, plus `SurrealClientResource.layer`)
* `kyo`: `Scope.run { for client <- SurrealClientResource(settings); ... yield () }` (`< (Scope & Async & Abort[Throwable])`)
* `rapid`: `SurrealClientResource(settings) { client => ... }` (bracket callback returning `rapid.Task`)
* `ox`: `supervised { val client = SurrealClientResource(settings); ... }` (the client closes with the scope)

All database calls inside the block stay identical. See [Runtimes](runtimes.md#acquiring-the-client) for complete
examples.

## Examples that compile

[examples/src/main/scala/surreal4s/examples](../examples/src/main/scala/surreal4s/examples) contains:

* one complete runnable rider/machine/brand graph application per runtime:
  [`RiderGraphCatsExample.scala`](../examples/src/main/scala/surreal4s/examples/RiderGraphCatsExample.scala),
  [`RiderGraphZioExample.scala`](../examples/src/main/scala/surreal4s/examples/RiderGraphZioExample.scala),
  [`RiderGraphKyoExample.scala`](../examples/src/main/scala/surreal4s/examples/RiderGraphKyoExample.scala),
  [`RiderGraphRapidExample.scala`](../examples/src/main/scala/surreal4s/examples/RiderGraphRapidExample.scala) and
  [`RiderGraphOxExample.scala`](../examples/src/main/scala/surreal4s/examples/RiderGraphOxExample.scala);
* [`ReadmeSnippets.scala`](../examples/src/main/scala/surreal4s/examples/ReadmeSnippets.scala), which compiles the
  code shown across the README and these guides on every build.

## Next

* [Connecting](connecting.md): settings, auth providers, TLS, reconnects, health checks and `Observer`.
* [Graph traversals](graph.md): the typed graph DSL in detail.
* [Tables and updates](tables-and-updates.md): CRUD, predicates, sorting and updates.
* [Transactions and sessions](transactions-and-sessions.md): generation-pinned transactions and isolated sessions.
