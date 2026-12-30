# Connecting

[← back to the README](../README.md) · [all guides](README.md)

How to configure `ClientSettings`, authenticate with static credentials or a rotating auth provider, enable TLS, tune
reconnects and frame limits, run health checks, and observe transport and request telemetry.

```scala
import javax.net.ssl.SSLContext
import scala.concurrent.duration.*

import surreal4s.*
import surreal4s.runtime.cats.SurrealClientResource
import surreal4s.runtime.cats.CatsInstances.given

val settings = ClientSettings
  .of("wss://db.example.com/ns/app/db/main/rpc")
  .withRootAuth("root", "root")
  .withConnectTimeout(10.seconds)
  .withRequestTimeout(30.seconds)
  .withPingInterval(30.seconds)
  .withMaxMessageBytes(16 * 1024 * 1024)
  .withReconnect(ReconnectPolicy.default)
```

* [Endpoints and URL scoping](#endpoints-and-url-scoping)
* [Handshake verification](#handshake-verification)
* [Authentication and JWT renewal](#authentication-and-jwt-renewal)
* [TLS and custom headers](#tls-and-custom-headers)
* [Timeouts, keepalive and reconnects](#timeouts-keepalive-and-reconnects)
* [Message size and stream buffers](#message-size-and-stream-buffers)
* [Health checks](#health-checks)
* [Observability (`Observer`)](#observability-observer)

## Endpoints and URL scoping

`ClientSettings.of(url)` requires a `ws://` or `wss://` URI. SurrealDB 4.0 supports two endpoint shapes:

* **URL-scoped** (`ws://host:port/ns/<ns>/db/<db>/rpc` or `/ns/<ns>/rpc`): SurrealDB binds the connection's root
  namespace and database during the WebSocket upgrade, so `surreal4s` skips an extra `use` RPC on handshake.
* **Unscoped** (`ws://host:port/rpc`): set `.withNamespace("app").withDatabase("main")` (or
  `.withNamespaceAndDatabase("app", "main")`) on `ClientSettings`, and `surreal4s` sends `use` automatically during
  handshake and after every reconnect.

In SurrealDB 4.0, a namespace or database that does not exist yet is not auto-created on `CREATE`. Ensure the target
namespace and database are defined before writing (`DEFINE NAMESPACE IF NOT EXISTS ...; DEFINE DATABASE IF NOT EXISTS ...;`),
or use the server's default `main` / `main`.

## Handshake verification

Every connection and reconnect runs a fixed handshake sequence before traffic is dispatched:

1. Negotiate WebSocket subprotocol `cbor.2`. Anything else aborts the socket with `SurrealError.UnsupportedSubprotocol`.
2. Call `version` and parse it via `ServerVersion.parse`. Non-4.x servers fail with
   `SurrealError.UnsupportedServerVersion`.
3. Send `use` (only for unscoped URLs with namespace/database configured).
4. Authenticate (re-authenticating with cached valid JWT, refreshing via refresh token, or running full auth).
5. Apply `initialVariables` via `set`.
6. On reconnect: restore open `SurrealSession`s (`attach` → `use` → auth → `set`; a failed session is isolated so it
   never blocks the root client or healthy sessions) and re-subscribe active `LiveRead` streams (emitting
   `ObserverEvent.LiveGap` and `LiveEvent.ResumedAfterGap`).

## Authentication and JWT renewal

`Auth` covers every SurrealDB 4.0 authentication mode:

| Case | Helper on `ClientSettings` | Wire behaviour |
| --- | --- | --- |
| `Auth.None` | default | unauthenticated |
| `Auth.Root(user, pass)` | `withRootAuth(user, pass)` | `signin` as root user |
| `Auth.Namespace(ns, user, pass)` | `withNamespaceAuth(ns, user, pass)` | `signin` scoped to namespace |
| `Auth.Database(ns, db, user, pass)` | `withDatabaseAuth(ns, db, user, pass)` | `signin` scoped to database |
| `Auth.Record(ns, db, access, params)` | `withRecordAuth(ns, db, access, params)` | `signin` via record access |
| `Auth.Token(jwt)` | `withToken(jwt)` | `authenticate` with bearer JWT |

`Auth.toString`, `Tokens.toString` and `ClientSettings.toString` redact passwords, record params and bearer tokens.

### Proactive renewal and `withAuthProvider`

When `signin` returns a JWT with an `exp` claim (on either the root connection or a `SurrealSession`), `surreal4s`
schedules proactive renewal `expiryMargin` (default 60 seconds) before expiry — or at 75% of the remaining lifetime
when the token's lifetime is shorter than `expiryMargin`, stopping automatically if a static token's `exp` does not
advance:

* If the server returned a `refresh` token, `surreal4s` tries the `refresh` RPC first and emits
  `ObserverEvent.TokenRefreshed(sessionId)` on success (`None` for root, `Some(sessionId)` for sessions).
* If there is no refresh token (or `refresh` fails), `surreal4s` falls back to re-running authentication.

When credentials or short-lived JWTs come from an external secret manager or identity provider, pass an effectful
`authProvider: F[Auth]` to `SurrealClientResource.withAuthProvider` (available on all five runtimes: `cats`, `zio`,
`kyo`, `rapid` and `ox`; on bare `SurrealClient.connect`, pass `authFetcher: Option[() => CompletableFuture[Auth]]`):

```scala
val freshAuth: IO[Auth] = IO.pure(Auth.Root("root", "root"))
SurrealClientResource.withAuthProvider[IO](ClientSettings.of("ws://localhost:8000/ns/main/db/main/rpc"), freshAuth)
```

## TLS and custom headers

* Pass a custom `javax.net.ssl.SSLContext` via `.withSslContext(sslContext)` (for private CAs or mutual TLS) on a
  `wss://` endpoint.
* Add HTTP upgrade headers via `.withHeader(name, value)`.
* Pre-populate root connection variables with `.withVariable(name, value)` and set the client's default `FieldNaming`
  with `.withFieldNaming(FieldNaming.snakeCase)`.

## Timeouts, keepalive and reconnects

| Setting | Default | What it controls |
| --- | --- | --- |
| `connectTimeout` | `10.seconds` | WebSocket upgrade and handshake RPC timeout |
| `requestTimeout` | `30.seconds` | default timeout for RPCs (overridable per read via `QueryOptions(timeout = Some(...))`) |
| `pingInterval` | `30.seconds` | keepalive `ping` interval (`Duration.Zero` disables background pings) |
| `pongTimeout` | `10.seconds` | timeout for background keepalive pings and `client.ping` |
| `expiryMargin` | `60.seconds` | how far ahead of JWT `exp` proactive renewal runs |
| `reconnect` | `ReconnectPolicy.default` | exponential backoff with jitter (`initialDelay = 100.millis`, `maxDelay = 10.seconds`, `multiplier = 2.0`, `jitterFactor = 0.2`, `maxAttempts = None`) |

Disable reconnects with `settings.withoutReconnect` (equivalent to `.withReconnect(ReconnectPolicy.disabled)`).

When a socket drops:

* In-flight RPCs already written to the socket fail with `SurrealError.OutcomeUnknown` — writes are never silently
  replayed.
* Requests still waiting in the outbound write queue before bytes reached the socket fail with `SurrealError.NotSent`.
* New requests arriving while reconnect is in progress wait for the new connection up to their `requestTimeout`.
* Open transactions pinned to the old generation fail with `SurrealError.TransactionAborted`.

## Message size and stream buffers

* **`maxMessageBytes`** defaults to `16 MiB` (`ClientSettings.DefaultMaxMessageBytes`) and may be configured between
  `1024` bytes and `128 MiB` (`ClientSettings.HardMaxMessageBytes`).
* Outbound encoded requests exceeding `maxMessageBytes` are rejected before writing with `SurrealError.NotSent`,
  leaving neighboring requests and the socket untouched.
* When a single inbound response exceeds `maxMessageBytes` (up to `HardMaxMessageBytes`), the transport reads the
  top-level CBOR `"id"` from the first 4 KiB prefix, discards the remaining fragments without buffering them, and fails
  **only that request** with `SurrealError.MessageTooLarge`. Sibling requests on the same socket keep running.
* **`streamBuffer`** (`StreamBufferOptions`, default `capacity = 256`, `livePendingCapacity = 1024`) bounds per-stream
  queues for `.provisionalStream` and `client.live`. A consumer that falls behind fails only its own stream with
  `SurrealError.SlowConsumer(capacity)` and sends `query_cancel` or `kill`.

## Health checks

| Method | Returns | Behaviour |
| --- | --- | --- |
| `client.version` | `F[ServerVersion]` | sends `version` RPC and returns `ServerVersion(raw, major, minor, patch)` |
| `client.ping` | `F[Boolean]` | sends `ping` with `settings.pongTimeout`, returning `false` on any error or timeout |
| `client.pingOrRaise(timeout)` | `F[Unit]` | sends `ping` with an explicit timeout and propagates `SurrealError` on failure |

## Observability (`Observer`)

Pass `observer = Some(obs)` to `SurrealClientResource` (recommended — dispatches connection lifecycle events
asynchronously in real time on all five runtimes) or `SurrealClient.connect` to receive lifecycle and RPC events:

```scala
val observer = new Observer[IO]:
  def onEvent(event: ObserverEvent): IO[Unit] =
    event match
      case ObserverEvent.RequestSucceeded(method, duration, _, _) =>
        IO.println(s"$method succeeded in ${duration.toMillis}ms")
      case ObserverEvent.RequestFailed(method, duration, error, _, _) =>
        IO.println(s"$method failed after ${duration.toMillis}ms: ${error.getMessage}")
      case _ =>
        IO.unit
```

`ObserverEvent` cases:

* `Connected(generation, serverVersion)` / `Disconnected(generation, reason)` / `Reconnecting(attempt, delay)`
* `RequestSent(method, sessionId, txId, unsafeSql)` — `unsafeSql` is `true` whenever a query includes `Sql.unsafeRaw`
* `RequestSucceeded(method, duration, sessionId, txId)`
* `RequestFailed(method, duration, error, sessionId, txId)`
* `LiveGap(liveQueryId, newLiveQueryId)`
* `TokenRefreshed(sessionId)`

An exception thrown by `observer.onEvent` is swallowed so telemetry failures never break database operations.
Secrets and SQL parameter values are never passed in `ObserverEvent`.
