# Testing

[← back to the README](../README.md) · [all guides](README.md)

Unit testing application code without a running SurrealDB server using `surreal4s-testkit`, fault-injection testing
behind `FaultProxy`, and running the live integration suite against SurrealDB 4.0.2.

```scala
libraryDependencies += "now.sendline" %% "surreal4s-testkit" % "1.1.0" % Test
```

```scala
import cats.effect.IO
import surreal4s.*
import surreal4s.runtime.cats.CatsStream
import surreal4s.runtime.cats.CatsInstances.given
import surreal4s.testkit.{RecordingObserver, ScriptedTransport}

val transport = new ScriptedTransport()
val observer  = new RecordingObserver[IO]()
val client    = transport.client[IO, CatsStream[IO]](observer = Some(observer))

val jettObj = SurrealValue.obj(
  "id"      -> SurrealValue.RecordIdVal("rider", RecordKey.Str("jett")),
  "name"    -> SurrealValue.Str("Jett"),
  "country" -> SurrealValue.Str("AU"),
)
transport.onMethod("query")(_ => Right(ScriptedTransport.okQueryResult(SurrealValue.arr(jettObj))))
```

* [`ScriptedTransport`](#scriptedtransport)
* [`RecordingObserver`](#recordingobserver)
* [`FaultProxy`](#faultproxy)
* [`RuntimeLaws`](#runtimelaws)
* [Integration tests (`it/`)](#integration-tests-it)

## `ScriptedTransport`

`ScriptedTransport` implements an in-memory transport behind a public, external-package-safe API and produces a real
`SurrealClient[F, S]` via `transport.client[F, S](observer = ...)` — exercising the real graph compiler, `sql"..."`
renderer, CBOR codec, transaction state machine, session tracker and stream bridges without opening a socket or
touching `surreal4s.internal`.

| Method | What it does |
| --- | --- |
| `onMethod(method)(req => Either[Throwable, SurrealValue])` | sets a persistent handler for an RPC method (`query`, `begin`, `commit`, `cancel`, `live`, `kill`, `attach`, `detach`, ...), receiving a public `RecordedRequest` |
| `enqueueMethod(method)(handler)` | queues a one-shot reply ahead of `onMethod` (useful for conflict-then-succeed retry tests) |
| `onQueryStream((reqId, req, sink) => ...)` | feeds public `ScriptedStreamFrame` values (`Begin`, `Rows`, `Value`, `Finished`, `End`) into a `ScriptedStreamSink` for `.provisionalStream` |
| `pushLiveFrame(liveId, frame)` | delivers a public `ScriptedLiveFrame` (`Notification` or `ResumedAfterGap`); buffers frames pushed *before* `live` completes to test pre-registration buffering |
| `simulateDisconnect(newLiveIds, cause)` | increments `generation`, fails active `query_stream` queues with `OutcomeUnknown`, emits `Disconnected`/`Reconnecting`/`LiveGap`/`Connected` to `Observer`, and emits `ResumedAfterGap` on active live queries |
| `recordedRequests` | `Vector[RecordedRequest]` of every RPC sent (method, decoded `SurrealValue` params, `sessionId`, `txId` and `expectedGeneration`) |
| `cancelledStreamIds` | `Vector[Long]` of `query_stream` request IDs canceled by early stop or `SlowConsumer` |
| `activeSessions` | `Vector[RecordedSession]` currently open (empty once `withSession` finishes) |

Helper builders on `ScriptedTransport`:

* `ScriptedTransport.okQueryResult(value)` — wraps a `SurrealValue` in a SurrealDB 4.0 `[{"status":"OK","result":...}]`
  statement array.
* `ScriptedTransport.errQueryResult(kind, detailKind, message)` — builds a structured SurrealDB 4.0 error statement.
* `ScriptedTransport.liveNotification(liveId, action, result, record)` — constructs a `ScriptedLiveFrame.Notification`.

`ScriptedTransport` does not interpret SurrealQL. Use it to verify client-side behavior, request shapes, error
handling, retries and stream lifecycle; use `it/` against a real SurrealDB 4.x instance to verify SurrealQL semantics
and wire compatibility.

## `RecordingObserver`

`RecordingObserver[F]` captures every `ObserverEvent` emitted by the client into a thread-safe log:

```scala
val observer = new RecordingObserver[IO]()
val client   = transport.client[IO, CatsStream[IO]](observer = Some(observer))
// after running operations:
val sent     = observer.events.collect { case e: ObserverEvent.RequestSent => e }
observer.clear()
```

## `FaultProxy`

`FaultProxy(targetHost, targetPort)` is a lightweight JDK `ServerSocket` TCP relay on `127.0.0.1` (ephemeral port via
`proxy.port`) for testing real socket failures against SurrealDB 4.x:

| Method | Fault injected |
| --- | --- |
| `cutAll(rst = true)` | sends TCP RST (`SO_LINGER = 0`) to every open client and upstream socket immediately |
| `cutAll(rst = false)` | closes sockets cleanly (TCP FIN) |
| `pause()` / `resume()` | stalls relaying in both directions to simulate a blackholed network |
| `dropAfterBytes(limit, rst)` / `clearByteLimit()` | cuts connections mid-stream after `limit` relayed bytes |
| `connectionCount` / `totalBytesRelayed` | counters for asserting reconnects and traffic |

`FaultProxy` extends `AutoCloseable` — always close it in a `.guarantee` / `finally` block.

## `RuntimeLaws`

`RuntimeLaws` is the shared behavioral test suite that all five runtime modules (`cats`, `zio`, `kyo`, `rapid`, `ox`) run in
CI as granular individual tests:

* `verifyEffectLaws`: `pure`/`delay`/`map`/`flatMap`/`suspend` error capture, `attempt`, `handleErrorWith`, `race`,
  `guaranteeCase` finalizer suppression and cancellation.
* `verifyCrudAndGraph`, `verifyReadValue`, `verifyPagedStream`: CRUD, typed graph traversal, buffered `.stream`, raw
  `.value`, keyset `.pagedStream` and `Observer`.
* `verifyTransactionCommit`, `verifyTransactionRollbackOnError`, `verifyTransactionGenerationPinning`,
  `verifyTransactionOptInRetry`: `begin`/`commit`, `cancel` on body error, `TransactionAborted` on disconnect, opt-in
  `RetryPolicy` on `TransactionConflict`.
* `verifySessions`: `attach`, `use`, `set`, guaranteed `detach` and snapshot cleanup.
* `verifyProvisionalStreamRows`, `verifyProvisionalStreamMultiStatement`, `verifyProvisionalStreamRetracted`,
  `verifyProvisionalStreamEarlyCancel`: rows, last-statement multi-statement parity, `StreamRetracted`, `query_cancel`.
* `verifyLivePreRegistrationAndKilled`, `verifyLiveServerError`, `verifyLiveDecodeFailedContinues`,
  `verifyLiveEarlyStopSendsKill`: pre-registration buffer, clean `KILLED`, `LiveQueryFailed` on `ERROR`, surviving
  `LiveEvent.DecodeFailed`, and `kill` on early stop.

## Integration tests (`it/`)

The `it` module compiles on **Scala 3.10.1** against the `3.9.0` library artifacts and tests against real SurrealDB
4.0.2 across three suites:

* `GraphItSpec` — full `rider -> machine -> brand` graph DSL (including `Table.ids`, `GraphPath.orderBy/limit`,
  `EdgeStep.where(...).reverse`), `Table` `FieldNaming.snakeCase` across ID ops, `SurrealOps` repository transaction
  rollback, `Read.value`, `RecordRange`, `Double` widening, `BigInt`, enums/ADTs/defaults/durations, `NotFound` on
  missing table, lossless round-trip of all SurrealDB 4.0 `cbor.2` types, `sql"..."` injection safety, `client.run`, and
  `withSession` isolation.
* `FaultInjectionItSpec` — 15 live fault and load scenarios through `FaultProxy` (2,000-query burst, TCP RST
  `OutcomeUnknown`, `RequestTimedOut`, isolated broken-session reconnect, transaction abort and rollback, fiber-cancel
  rollback, `TransactionConflict` + opt-in retry, `Observer` lifecycle events + `LiveGap` + `LiveEvent.ResumedAfterGap`,
  `LiveEvent.DecodeFailed` resilience, `KILLED` on `REMOVE TABLE`, isolated `SlowConsumer`, `pagedStream` backpressure
  on large tables, multi-statement `provisionalStream` + `StreamRetracted`, isolated inbound `MessageTooLarge` and
  outbound `NotSent`, and short-lived `SessionExpired` / `TokenExpired`).
* `MultiRuntimeItSpec` — runs graph traversals, transaction rollback and disconnect recovery on `cats-effect`, `ZIO`,
  `Kyo` (including `SurrealClientResource.withAuthProvider`) and `rapid`.

Run with Docker / Testcontainers (starts `surrealdb/surrealdb:v4.0.2` automatically):

```bash
sbt "it/testOnly *"
```

Or point `it/` at an already running SurrealDB 4.x instance (for example `surreal start --user root --pass root --bind 127.0.0.1:18765 memory`):

```bash
SURREAL4S_TEST_ENDPOINT=127.0.0.1:18765 sbt "it/testOnly *"
```

`SurrealTestServer` never silently skips tests when Docker is unavailable — if neither `SURREAL4S_TEST_ENDPOINT` nor a
working Docker daemon is present, the suite fails loudly.
