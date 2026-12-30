# Runtimes

[← back to the README](../README.md) · [all guides](README.md)

The effects and streams come from [bridge4s](https://github.com/Sendline-now/bridge4s). Each runtime module provides three
`given` instances through a single import:

* `Effect[F]`, which is `bridge4s.AsyncEffect[F]`;
* `StreamBridge[F, S]`, which makes and reads the runtime's stream type `S[A]`;
* `Streamable[S, A]`, which says that `S` can hold an `A`.

| Module | Effect | Stream | Import | Notes |
| --- | --- | --- | --- | --- |
| `surreal4s-cats` | any `F` with `cats.effect.kernel.Async` | `fs2.Stream` | `surreal4s.runtime.cats.CatsInstances.given` | alias `CatsStream[F]` |
| `surreal4s-zio` | `zio.Task` | `zio.stream.ZStream` | `surreal4s.runtime.zio.ZioInstances.given` | alias `ZioStream` |
| `surreal4s-kyo` | `A < (Async & Abort[Throwable])` | `kyo.Stream` | `surreal4s.runtime.kyo.KyoInstances.given` | aliases `KIO`, `KStream`; requires JDK 25 |
| `surreal4s-rapid` | `rapid.Task` | `rapid.Stream` | `surreal4s.runtime.rapid.RapidInstances.given` | alias `RapidStream` |
| `surreal4s-ox` | `Direct[A]`, which is `Ox ?=> A` | `ox.flow.Flow` | `surreal4s.runtime.ox.OxInstances.given` | aliases `Direct`, `DirectFlow`; requires JDK 21 |

* [Acquiring the client](#acquiring-the-client)
* [How the runtimes differ](#how-the-runtimes-differ)
* [What counts as an error](#what-counts-as-an-error)
* [A runtime of your own](#a-runtime-of-your-own)

## Acquiring the client

`SurrealClient.connect[F, S](settings, observer, authFetcher)` returns a bare `F[SurrealClient[F, S]]` that you close
yourself. Every runtime module also provides `SurrealClientResource` in that runtime's resource idiom:

```scala
// cats — cats.effect.Resource[F, SurrealClient[F, CatsStream[F]]]
import surreal4s.runtime.cats.SurrealClientResource
import surreal4s.runtime.cats.CatsInstances.given

SurrealClientResource[IO](settings).use { client =>
  client.select(machines).stream.compile.toVector
}
```

```scala
// zio — ZIO[Scope, Throwable, SurrealClient[Task, ZioStream]] (plus SurrealClientResource.layer)
import zio.ZIO
import surreal4s.runtime.zio.SurrealClientResource
import surreal4s.runtime.zio.ZioInstances.given

ZIO.scoped {
  for
    client <- SurrealClientResource(settings)
    bikes  <- client.select(machines).stream.runCollect.map(_.toVector)
  yield bikes
}
```

```scala
// kyo — SurrealClient[KIO, KStream] < (Scope & Async & Abort[Throwable])
import kyo.Scope
import surreal4s.runtime.kyo.SurrealClientResource
import surreal4s.runtime.kyo.KyoInstances.given

Scope.run {
  for
    client <- SurrealClientResource(settings)
    bikes  <- client.select(machines).stream.run.map(_.toVector)
  yield bikes
}
```

```scala
// rapid — bracket callback (rapid has no composable Resource/Scope value)
import surreal4s.runtime.rapid.SurrealClientResource
import surreal4s.runtime.rapid.RapidInstances.given

SurrealClientResource(settings) { client =>
  client.select(machines).stream.toVector
}
```

```scala
// ox — the client closes with the supervised scope
import ox.supervised
import surreal4s.runtime.ox.SurrealClientResource
import surreal4s.runtime.ox.OxInstances.given

supervised {
  val client = SurrealClientResource(settings)
  client.select(machines).stream.runToList()
}
```

All five runtimes also expose
`SurrealClientResource.withAuthProvider(settings, authProvider, observer)` for effectful credential rotation. `zio`
additionally exposes `SurrealClientResource.layer(settings, observer)` returning a
`ZLayer[Any, Throwable, SurrealClient[Task, ZioStream]]`.

Complete runnable programs for all five runtimes live in
[examples/src/main/scala/surreal4s/examples](../examples/src/main/scala/surreal4s/examples).

## How the runtimes differ

All `SurrealClient`, `SurrealSession`, graph, SQL, transaction and live-query calls are identical across the five
backends. The visible differences come from the underlying effect libraries:

| | `cats` | `zio` | `kyo` | `rapid` | `ox` |
| --- | --- | --- | --- | --- | --- |
| Cancelled transaction sends `cancel` | yes | yes | yes | no (server timeout / close) | yes |
| `Effect.monotonic` | runtime clock | `Clock.nanoTime` | `System.nanoTime` | `System.nanoTime` | `System.nanoTime` |
| `Stream.take(n)` finalizer timing (`query_cancel` / `kill`) | synchronous before `take` returns | synchronous before `take` returns | asynchronous (`Scope` drain fiber in kyo `1.0.0-RC7`) | synchronous before `take` returns | synchronous before `take` returns |
| `Stream.take(n)` on a live source | completes after `n` elements | completes after `n` elements | completes after `n` elements | waits for element `n + 1` to arrive before stopping | completes after `n` elements |
| Minimum JVM | JDK 17 | JDK 17 | **JDK 25** | **JDK 21** | **JDK 21** |
| Binary compatibility | MiMa | MiMa | outside promise while kyo is RC | MiMa | MiMa |

Notes worth knowing:

* **Cats Effect lazy finalizers:** `cats.effect.IO.guaranteeCase` evaluates its finalizer function eagerly for
  `Outcome.canceled` before running the body. `CatsEffectInstance` wraps finalizers in `F.defer` so `Effect[F]` has the
  same lazy finalizer semantics on all five runtimes.
* **Kyo stream tags:** `kyo.Stream` requires `Tag[Emit[Chunk[A]]]` at the call site where `A` is concrete.
  `KyoInstances.given` supplies `Streamable[KStream, A]` carrying that tag automatically. In generic code over an
  abstract `A`, add a `Streamable[S, A]` context bound (as `RuntimeLaws` does).
* **Kyo early-stop finalizers:** in `kyo 1.0.0-RC7`, `Scope.Finalizer.close` drains async finalizers on a detached
  fiber on abnormal exit (`Stream.take(n)`). `query_cancel` and `kill` are still sent, just asynchronously after
  `take(n).run` returns.
* **ox runs a call where it is written:** `val bikes = client.select(machines).all` has the rows by the next line. Under
  `-Wvalue-discard` drop a result with `val _ =`, because the usual `: Unit` does not silence the compiler here.

## What counts as an error

All five runtimes pass the same `RuntimeLaws.verifyEffectLaws` contract:

* Synchronous exceptions thrown inside `delay`, `map`, `flatMap` or `suspend` stay in the effect's error channel and
  are observed by `attempt` and `handleErrorWith`.
* On `zio`, a `ZIO.die` defect is never caught by `attempt` or `handleErrorWith`, rolls back an enclosing
  `client.transaction` (the finalizer sees `ExitCase.Errored`), and continues propagating as a defect.
* A finalizer error on `ExitCase.Succeeded` fails the effect; on `ExitCase.Errored(original)` it is attached via
  `original.addSuppressed(finalizerError)` so the primary error is never masked.

## A runtime of your own

[Write the instances of bridge4s](https://github.com/Sendline-now/bridge4s/blob/main/docs/testing.md#write-an-instance),
then verify your backend against `RuntimeLaws` from `surreal4s-testkit`:

```scala
import surreal4s.testkit.RuntimeLaws

RuntimeLaws.verifyEffectLaws[MyF](runMyF)
RuntimeLaws.verifyCrudAndGraph[MyF, MyStream](runMyF, collectMyStream)
RuntimeLaws.verifyReadValue[MyF, MyStream](runMyF)
RuntimeLaws.verifyPagedStream[MyF, MyStream](collectMyStream)
RuntimeLaws.verifyTransactionCommit[MyF, MyStream](runMyF)
RuntimeLaws.verifyTransactionRollbackOnError[MyF, MyStream](runMyF)
RuntimeLaws.verifyTransactionGenerationPinning[MyF, MyStream](runMyF)
RuntimeLaws.verifyTransactionOptInRetry[MyF, MyStream](runMyF)
RuntimeLaws.verifySessions[MyF, MyStream](runMyF)
RuntimeLaws.verifyProvisionalStreamRows[MyF, MyStream](collectMyStream)
RuntimeLaws.verifyProvisionalStreamMultiStatement[MyF, MyStream](collectMyStream)
RuntimeLaws.verifyProvisionalStreamRetracted[MyF, MyStream](collectMyStream)
RuntimeLaws.verifyProvisionalStreamEarlyCancel[MyF, MyStream](takeMyStream)
RuntimeLaws.verifyLivePreRegistrationAndKilled[MyF, MyStream](collectMyStream)
RuntimeLaws.verifyLiveServerError[MyF, MyStream](collectMyStream)
RuntimeLaws.verifyLiveDecodeFailedContinues[MyF, MyStream](collectMyStream)
RuntimeLaws.verifyLiveEarlyStopSendsKill[MyF, MyStream](takeMyStream)
```

`runtime/cats` is the shortest reference implementation.
