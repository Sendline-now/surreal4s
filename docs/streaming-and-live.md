# Streaming and live queries

[← back to the README](../README.md) · [all guides](README.md)

Reading results as vectors, single rows, raw values, buffered streams, keyset-paginated streams, incremental
`query_stream` streams, and push-based live queries.

```scala
import surreal4s.*

val all: IO[Vector[Record[Machine]]]        = client.select(machines).all
val one: IO[Record[Machine]]                = client.select(machines).where(_.model === "CRF450R").one
val safe: fs2.Stream[IO, Record[Machine]]   = client.select(machines).stream
val paged: fs2.Stream[IO, Record[Machine]]  = client.select(machines).pagedStream(pageSize = 1000)
val inc: fs2.Stream[IO, Record[Machine]]    = client.select(machines).provisionalStream
val live: fs2.Stream[IO, LiveEvent[Machine]] = client.live(machines).stream
```

* [Reading results (`Read`)](#reading-results-read)
* [`.stream`, `.pagedStream` and `.provisionalStream`](#stream-pagedstream-and-provisionalstream)
* [Live queries (`client.live` / `client.liveQuery`)](#live-queries-clientlive--clientlivequery)
* [`LiveEvent[A]` and `LiveDiffEvent`](#liveeventa-and-livediffevent)
* [Pre-registration buffer, reconnect gaps and `KILLED`](#pre-registration-buffer-reconnect-gaps-and-killed)
* [Filtered live queries caveat](#filtered-live-queries-caveat)
* [Backpressure and `SlowConsumer`](#backpressure-and-slowconsumer)

## Reading results (`Read`)

`client.select(table)`, `client.select(range)`, `client.select(path)` and `client.query[A](sql)` all return a
`Read[F, S, A]` (or its subtype `TableRead[F, S, A]`):

| Terminal | Returns | Behaviour |
| --- | --- | --- |
| `.all` | `F[Vector[A]]` | decodes rows from the last statement of a buffered `query` RPC (unwrapping a top-level CBOR array as rows) |
| `.one` | `F[A]` | requires **exactly one** row; fails with `SurrealError.CardinalityError("1", count)` on 0 or >1 rows |
| `.option` | `F[Option[A]]` | allows 0 or 1 row; fails with `SurrealError.CardinalityError("0 or 1", count)` on >1 rows |
| `.first` | `F[Option[A]]` | returns `headOption` of the result |
| `.value` | `F[A]` | decodes the last statement's CBOR value directly via `SurrealDecoder[A]` without array-as-rows unwrapping (use for `RETURN [1, 2, 3]` as `Vector[Int]` or `RETURN NONE` as `Option[Int]`) |
| `.stream` | `S[A]` | buffered `query` RPC emitted into `S[A]` |
| `.provisionalStream` | `S[A]` | incremental `query_stream` RPC emitting only the last statement's rows/values |

`TableRead[F, S, A]` adds `.pagedStream(pageSize = 1000): S[Record[A]]` for large tables with true consumer-driven
backpressure.

Customize a read before calling a terminal with `.withOptions(QueryOptions(timeout = Some(10.seconds)))` or
`.withNaming(FieldNaming.snakeCase)`.

## `.stream`, `.pagedStream` and `.provisionalStream`

Choose based on result size, consumer speed, and whether you can tolerate provisional rows:

* **`.stream` (safe default for moderate results):** executes a standard `query` RPC, verifies that every statement
  succeeded before emitting anything, and feeds the decoded `Vector[A]` into `S[A]`. Bounded by
  `ClientSettings.maxMessageBytes` (default 16 MiB).
* **`TableRead.pagedStream(pageSize = 1000)` (recommended for large tables and slow consumers):** fetches pages lazily
  on consumer demand using keyset pagination (`WHERE id > $lastId ORDER BY id ASC LIMIT $pageSize`) over regular
  committed `query` RPCs.
  * **True backpressure and constant memory:** the next page is never requested until the consumer pulls the previous
    page, so slow consumers never hit `SlowConsumer` and huge tables never hit `MessageTooLarge` or emit provisional
    rows.
  * Preserves any `.where(...)` / `.filter(...)` predicate and `.limit(n)` cap. Because keyset pagination requires
    `ORDER BY id ASC`, calling `.pagedStream` after custom `.orderBy(...)` or `.start(...)` throws
    `IllegalArgumentException`.
* **`.provisionalStream`:** opens a SurrealDB 4.0 `query_stream` and yields rows from the final statement incrementally
  through a bounded queue (`StreamBufferOptions.capacity`, default 256 frames).
  * **Server push without TCP backpressure:** SurrealDB pushes `query_stream` frames at server speed; if the consumer
    cannot drain faster than the server produces, the bounded buffer overflows and fails that stream with
    `SurrealError.SlowConsumer`. Prefer `.pagedStream` when scanning large tables with a slow consumer.
  * **Provisional semantics:** rows arrive *before* the enclosing statement or transaction has committed. If the
    statement fails mid-stream after emitting rows, the stream terminates with
    `SurrealError.StreamRetracted(emittedRows, serverError)`. Secondary `QueryNotExecuted` / `QueryCancelled` frames are
    deferred so `serverError` carries the true root cause (such as `SurrealError.Thrown`).
  * **Multi-statement parity:** `.provisionalStream` emits rows/values only for the last statement (matching `.all` and
    `.stream`) while still checking every statement's `finished` frame for server errors.
  * **Early stop / cancellation:** taking a prefix (`.take(n)`) or canceling the stream sends `query_cancel` for the
    active stream ID so the server stops producing rows.

## Live queries (`client.live` / `client.liveQuery`)

Three entry points open a `LiveRead[F, S, A]`:

```scala
val wholeTable: LiveRead[IO, CatsStream[IO], Machine] =
  client.live(machines)

val filtered: LiveRead[IO, CatsStream[IO], Machine] =
  client.live(machines.where(_.cc >= 450))

val customSql: LiveRead[IO, CatsStream[IO], Machine] =
  client.liveQuery[Machine](sql"LIVE SELECT * FROM $machines WHERE cc >= ${450}")
```

* `client.live(table)` uses SurrealDB's native `live` RPC.
* `client.live(table.where(...))` and `client.liveQuery(sql)` execute `LIVE SELECT ...` over the `query` RPC and track
  the returned live query UUID.
* Override decoding naming with `.withNaming(FieldNaming.snakeCase)` and per-stream buffer capacity with
  `.withBufferCapacity(512)`.

## `LiveEvent[A]` and `LiveDiffEvent`

Call `.stream` for full decoded records (`LiveEvent[A]`):

| Case | Meaning |
| --- | --- |
| `LiveEvent.Created(record: Record[A])` | a matching record was created |
| `LiveEvent.Updated(record: Record[A])` | a matching record was updated |
| `LiveEvent.Deleted(id: RecordId[A], previous: Option[A])` | a record was deleted (`previous` is `Some` when the server sent the full prior record, `None` when only its ID was available) |
| `LiveEvent.DecodeFailed(action: String, recordId: Option[RecordId[A]], error: DecodingError)` | a `CREATE` or `UPDATE` notification could not be decoded into `A` (for example a schema drift or corrupt field); the live stream stays alive and continues delivering subsequent events |
| `LiveEvent.ResumedAfterGap(liveQueryId: UUID, cause: Throwable)` | the WebSocket reconnected and re-subscribed under `liveQueryId`; changes during the disconnect may have been missed — resynchronize local state if needed |
| `LiveEvent.Killed(liveQueryId: UUID)` | the server ended the live query (for example `REMOVE TABLE` or an external `KILL`); the stream completes cleanly right after emitting this event |

Call `.diffStream` for JSON Patch-style diffs (`LIVE SELECT DIFF` / `live(table, true)`), yielding `LiveDiffEvent`
(`Created`, `Updated`, `Deleted` carrying `Option[RecordId[Any]]` and `Vector[LiveDiffOp(op, path, value)]`, plus
`ResumedAfterGap` and `Killed`).

If SurrealDB emits a live notification with action `"ERROR"`, the stream fails with
`SurrealError.LiveQueryFailed(liveQueryId, detail, serverError)`.

Stopping or canceling a live stream sends the `kill` RPC automatically (unless the server already terminated the stream
with `KILLED` or `ERROR`).

## Pre-registration buffer, reconnect gaps and `KILLED`

* **Bounded pre-registration buffering (zero leak):** SurrealDB can push the first live notification on the WebSocket
  before the client has finished registering the UUID returned by the `live` RPC. While a `live` / `LIVE SELECT` open or
  reconnect restoration is in flight, the transport buffers compact copies of notifications for unknown UUIDs (up to
  `StreamBufferOptions.livePendingCapacity`, default 1,024 per UUID, across at most 64 pending UUIDs) and drains them in
  order as soon as registration completes. Notifications for unknown UUIDs arriving when no open is in flight are
  discarded immediately and any residual entries are cleared once all in-flight opens finish.
* **Reconnect restoration:** when the WebSocket drops and reconnects, the transport re-subscribes every active live
  stream before handing the new connection back to callers, updates its tracked UUID, emits
  `ObserverEvent.LiveGap(oldId, newId)`, and emits `LiveEvent.ResumedAfterGap(newId, cause)` onto the stream. Subsequent
  `kill` calls automatically target the new UUID.
* **Server-side `KILLED`:** once `KILLED` arrives, the subscription is removed immediately, `LiveEvent.Killed` is
  delivered to the consumer, and the stream terminates cleanly without sending a redundant `kill` RPC.

## Filtered live queries caveat

SurrealDB evaluates `WHERE` on each write independently and does **not** track previous match membership. When a record
that previously matched `machines.where(_.cc >= 450)` is updated so that `cc` drops to `250`, SurrealDB emits **no**
notification at all. If your consumer needs to detect records leaving a filtered view, subscribe to the whole table
with `client.live(machines)` and filter downstream.

## Backpressure and `SlowConsumer`

Each `.provisionalStream` and `client.live` stream owns an isolated bounded queue (`StreamBufferOptions.capacity`,
default 256, or `.withBufferCapacity(n)` on `LiveRead`).

If the server pushes frames faster than the consumer drains them and the queue fills:

1. That stream's queue transitions into a failed state with `SurrealError.SlowConsumer(capacity)`.
2. The transport immediately sends `query_cancel` or `kill` for that stream.
3. The WebSocket stays open and every other request, transaction and sibling stream on the same `SurrealClient`
   continues unaffected.
