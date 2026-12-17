# Transactions and sessions

[← back to the README](../README.md) · [all guides](README.md)

Interactive SurrealDB 4.0 transactions with explicit scope safety (`SurrealTransaction[F, S]`), generation pinning and
opt-in conflict retries, plus isolated server-side sessions that never mutate the shared root client.

```scala
import scala.concurrent.duration.*
import surreal4s.*

val options = TransactionOptions.default
  .withIsolation(Isolation.Serializable)
  .withRetryPolicy(RetryPolicy(maxRetries = 3, initialDelay = 25.millis))

client.transaction(options) { tx =>
  for
    jett <- tx.create(riders.id("jett"), Rider("Jett Lawrence", "AU"))
    crf  <- tx.create(machines.id("crf450"), Machine("CRF450R", 450))
    _    <- tx.relate(jett.id, rode, crf.id, Rode(season = 2026))
  yield jett
}
```

* [How `client.transaction` works](#how-clienttransaction-works)
* [Writing repositories that work inside and outside transactions](#writing-repositories-that-work-inside-and-outside-transactions)
* [Commit, cancel and generation pinning](#commit-cancel-and-generation-pinning)
* [Transaction options and opt-in retries](#transaction-options-and-opt-in-retries)
* [Why `run`, nested `transaction` and `live` are not on `SurrealTransaction`](#why-run-nested-transaction-and-live-are-not-on-surrealtransaction)
* [Isolated sessions (`client.withSession`)](#isolated-sessions-clientwithsession)
* [Session state and token renewal across reconnects](#session-state-and-token-renewal-across-reconnects)

## How `client.transaction` works

`client.transaction(options) { tx => ... }` passes an explicit `tx: SurrealTransaction[F, S]`:

1. Sends `begin` (with optional isolation / read-only options) and records the returned transaction UUID together with
   the current WebSocket connection generation.
2. Runs `body(tx)`. Every call on `tx` attaches `txn` to the RPC and checks `tx.isActive` and the connection generation.
3. On normal completion of `body`, marks `tx` finalized and sends `commit` inside the uncancelable `bracketCase` release
   hook so `commit` runs to server reply.
4. On any error or fiber cancellation while `body` is running, marks `tx` finalized and sends best-effort `cancel`.

## Writing repositories that work inside and outside transactions

Because `SurrealClient[F, S]`, `SurrealSession[F, S]` and `SurrealTransaction[F, S]` all extend `SurrealOps[F, S]`,
write repository classes or helper methods against `SurrealOps[F, S]`:

```scala
def addStint(ops: SurrealOps[IO, CatsStream[IO]], r: RecordId[Rider], m: RecordId[Machine]): IO[Unit] =
  ops.relate(r, rode, m, Rode(2026)).void

// Outside a transaction:
addStint(client, jett.id, crf.id)

// Inside a transaction:
client.transaction() { tx =>
  addStint(tx, jett.id, crf.id)
}
```

There is no implicit default context that could silently route a helper call outside a transaction: passing `tx` binds
every statement inside `addStint` to that transaction, and forgetting to pass `tx` is visible right at the call site.

## Commit, cancel and generation pinning

Every interactive transaction in SurrealDB 4.0 belongs to the WebSocket connection that opened it:

* If the socket drops mid-transaction, the server rolls the transaction back automatically.
* `surreal4s` pins every `SurrealTransaction` to its socket `generation`. Any subsequent call on `tx` sees the
  generation mismatch and fails immediately with `SurrealError.TransactionAborted` — it never silently runs a
  transaction statement on a fresh reconnected socket outside the transaction.
* Calling a statement on a `SurrealTransaction` after the block has exited (already committed or canceled) also fails
  with `SurrealError.TransactionAborted`.
* **Cancellation semantics:** on `cats`, `zio` and `kyo`, canceling the fiber while `body` is running sends `cancel`
  immediately so uncommitted writes are rolled back. Once `body` finishes and `commit` begins, `commit` runs
  uncancelably until the server responds (a `commit` already sent to the server cannot be rolled back by the client). On
  `rapid`, `guaranteeCase` observes `Succeeded` and `Errored` only, so an externally canceled fiber relies on server
  timeout or socket close.

## Transaction options and opt-in retries

`TransactionOptions` defaults to server defaults and **no retries** (`RetryPolicy.none`):

```scala
val readOnly = TransactionOptions.default
  .withIsolation(Isolation.Snapshot)
  .withReadOnly(ReadOnlyOptions(maxStaleness = Some(5.seconds), strict = false))

val withRetries = TransactionOptions.default
  .withRetryPolicy(RetryPolicy(maxRetries = 5, initialDelay = 20.millis, maxDelay = 1.second))
```

* By default, a concurrent write conflict surfaces directly as `SurrealError.TransactionConflict` (or
  `StatementFailed(TransactionConflict, ...)`).
* When `retryPolicy.maxRetries > 0`, `surreal4s` retries the whole transaction body with exponential backoff and jitter
  (`RetryPolicy.delayForRetry`) **only** on `TransactionConflict`.
* Business errors, validation failures, `NotFound`, `AlreadyExists` and `TransactionAborted` are never retried.
* Keep non-database side effects out of any transaction body configured with a `RetryPolicy`, since the body can run
  more than once.

## Why `run`, nested `transaction` and `live` are not on `SurrealTransaction`

`SurrealConnectionOps[F, S]` (extended by `SurrealClient` and `SurrealSession`) adds `run`, `transaction`, `live` and
`liveQuery`. `SurrealTransaction[F, S]` extends `SurrealOps[F, S]` directly and intentionally omits those methods:

* SurrealDB 4.0 ignores `txn` on the `run` RPC — invoke functions inside a transaction via
  `tx.query[A](sql"RETURN fn::...($arg)")`.
* SurrealDB interactive transactions do not nest — extract shared logic into a helper accepting `SurrealOps[F, S]`.
* Live queries outlive a transaction block and belong on `client` or `session`.

## Isolated sessions (`client.withSession`)

SurrealDB 4.0 supports multiple isolated sessions over a single WebSocket via `attach` / `detach`. `surreal4s` places
every session-mutating RPC **only** on `SurrealSession[F, S]`, never on the shared root `SurrealClient`:

```scala
client.withSession() { session =>
  for
    _      <- session.signin(Auth.Root("root", "root"))
    _      <- session.use(Some("tenant_a"), Some("main"))
    _      <- session.set("actor", "alice")
    actor  <- session.query[String](sql"RETURN $$actor").one
    riders <- session.select(riders).all
  yield (actor, riders)
}
```

| Method on `SurrealSession` | Behaviour |
| --- | --- |
| `use(namespace, database)` | switches namespace and/or database for this session only |
| `signin(auth)` | authenticates this session and returns `Tokens(access, refresh)` |
| `signup(auth: Auth.Record)` | signs up a record user in this session and returns `Tokens` |
| `authenticate(token)` | authenticates this session with a bearer JWT |
| `invalidate` | clears this session's authentication |
| `set(name, value)` / `unset(name)` | sets or removes a session variable (`Identifier.validateVariableName` rejects `access`, `auth`, `token`, `session`) |
| `reset` | resets namespace, database, auth and variables on this session |

* **`clone = false` (default):** opens a blank, unauthenticated session — you explicitly call `signin`/`authenticate`
  and `use` inside the block. This guarantees a tenant session never accidentally inherits root credentials.
* **`clone = true`:** copies the root client's configured namespace, database, authentication and `initialVariables`
  into the newly attached session before entering the block.
* `withSession` always sends best-effort `detach` on exit (success, error or cancellation) and removes the session from
  reconnect tracking.
* Transactions opened via `session.transaction() { tx => ... }` are scoped to that session.

## Session state and token renewal across reconnects

While a `withSession` block is open, the transport snapshots the session's `namespace`, `database`, `auth`, `tokens`
and `variables`:

* **Proactive session token renewal:** when `session.signin` (or a `refresh`-enabled `signup`) returns a JWT with an
  `exp` claim, the transport schedules proactive renewal (`refresh` RPC if a refresh token is present, otherwise
  re-`signin`) and emits `ObserverEvent.TokenRefreshed(Some(sessionId))`. Renewal timers are canceled on `invalidate`,
  `reset`, or session exit.
* **Isolated reconnect restoration:** when the WebSocket reconnects, the handshake restores every open session
  (`attach` → `use` → `authenticate` / `refresh` / `signin` → `set`). If one session fails to restore (for example its
  static bearer token expired or its user was removed), **only that session** is marked failed — subsequent calls on
  that session receive the authentication error, while the root client and all healthy sessions reconnect and continue
  without blocking.
