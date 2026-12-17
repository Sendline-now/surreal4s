# Errors

[← back to the README](../README.md) · [all guides](README.md)

Every error raised by `surreal4s` extends the sealed `SurrealError` hierarchy, so handling failures is an exhaustive
pattern match rather than inspecting numeric codes or matching error message strings.

```scala
import surreal4s.SurrealError

client.create(riders.id("jett"), Rider("Jett", "AU")).recoverWith {
  case _: SurrealError.AlreadyExists       => client.upsert(riders.id("jett"), Rider("Jett", "AU"))
  case _: SurrealError.TransactionConflict => retry
  case _: SurrealError.NotSent             => retry
}
```

* [Server errors (`SurrealError.ServerError`)](#server-errors-surrealerrorservererror)
* [Connection, timeout and write-outcome errors](#connection-timeout-and-write-outcome-errors)
* [Stream, live-query and decoding errors](#stream-live-query-and-decoding-errors)
* [How SurrealDB 4.0 errors are classified](#how-surrealdb-40-errors-are-classified)
* [What is safe to log](#what-is-safe-to-log)

## Server errors (`SurrealError.ServerError`)

Every `ServerError` carries `details: ServerErrorDetails(kind, detailKind, detailSubKind, code, serverMessage, serverCause)`
along with convenience accessors `kind`, `detailKind` and `code`:

| Case | Raised for |
| --- | --- |
| `TransactionConflict` | optimistic concurrency / transaction write conflict (`Query/TransactionConflict`, `Tx/Conflict`, etc.) |
| `QueryTimedOut` | server-side query timeout (`Query/TimedOut`) |
| `QueryCancelled` | query canceled by server or `query_cancel` (`Query/Cancelled`) |
| `QueryNotExecuted` | statement skipped because an earlier statement in the transaction failed (`Query/NotExecuted`) |
| `StatementFailed(rootCause, failures)` | multi-statement query with multiple errors; `rootCause` skips secondary `QueryNotExecuted`/`QueryCancelled` entries while `failures` preserves every `(index, ServerError)` |
| `TokenExpired` | JWT bearer token expired (`NotAllowed/Auth/TokenExpired`) |
| `SessionExpired` | server-side session expired (`NotAllowed/Auth/SessionExpired`) |
| `AuthenticationFailed` | invalid credentials or anonymous access rejected (`NotAllowed/Auth/...`) |
| `PermissionDenied` | authenticated caller lacks table/record/scope permission (`NotAllowed/...`) |
| `NotFound` | missing namespace, database, table, record or function (`NotFound/...`) |
| `AlreadyExists` | duplicate record ID or unique index violation (`AlreadyExists/...`) |
| `ValidationFailed` | schema, assertion or input validation failure (`Validation/...`) |
| `ConfigurationError` | server configuration or feature restriction (`Configuration/...`) |
| `Thrown` | explicit SurrealQL `THROW ...` (`Thrown`) |
| `SerializationError` | server rejected wire encoding (`Serialization/...`) |
| `ServerInternal` | any other structured server error (`Internal` or unrecognized `kind`) |

## Connection, timeout and write-outcome errors

| Case | Safe to retry blindly? | Raised for |
| --- | --- | --- |
| `ConnectionFailed(detail, cause)` | yes (no request sent) | initial connect failure, reconnect exhausted, or socket drop with reconnect disabled |
| `UnsupportedServerVersion(version)` | no | handshake `version` RPC returned a non-4.x server |
| `UnsupportedSubprotocol(negotiated)` | no | server did not negotiate `cbor.2` |
| `NotSent(detail, cause)` | **yes** | connection dropped, client closed, timeout expired while still in the write queue, or encoded outbound request exceeded `ClientSettings.maxMessageBytes` before bytes reached the socket |
| `RequestTimedOut(method, timeout)` | **no** | client-side `requestTimeout` / `QueryOptions.timeout` elapsed *after* bytes were handed to the socket — the server keeps executing the RPC and may still commit a write |
| `OutcomeUnknown(detail, cause)` | **no** | connection dropped or WebSocket send failed *after* bytes were handed to the socket — the server may have executed the write |
| `TransactionAborted(detail, cause)` | restart transaction | connection dropped during an active transaction (generation mismatch), transaction already finalized, or used on the wrong session |
| `MessageTooLarge(receivedBytes, maxMessageBytes)` | no (paginate or raise cap) | inbound CBOR reply exceeded `ClientSettings.maxMessageBytes`; isolated to the offending request ID when under `HardMaxMessageBytes` |
| `ProtocolViolation(detail)` | no | malformed RPC envelope, unexpected WebSocket text frame or invalid `query_stream` frame sequence |

**Important note on timeouts and fiber cancellation:** SurrealDB's `query` RPC has no wire-level cancellation frame
(only `query_stream` supports `query_cancel`, and interactive transactions support `cancel`). When a regular `query`
times out on the client (`RequestTimedOut`) or its fiber is canceled after the bytes have been sent, **the server
continues running that statement to completion**, so writes may still land in the database. Use idempotent keys or
interactive transactions (`client.transaction`) whenever you need atomic rollback on cancellation.

## Stream, live-query and decoding errors

| Case | Raised for |
| --- | --- |
| `StreamRetracted(emittedRows, serverError)` | `.provisionalStream` received a server error *after* already emitting `emittedRows > 0` rows |
| `SlowConsumer(capacity)` | a `.provisionalStream` or `client.live` consumer fell behind its bounded queue; isolated to that stream only |
| `LiveQueryFailed(liveQueryId, detail, serverError)` | SurrealDB sent an `ERROR` action on a live query |
| `DecodingFailed(error: DecodingError)` | CBOR response did not match the requested `SurrealDecoder` (carries exact `FieldPath` — see [CBOR codecs](codecs.md#strictness-decodingerror-and-fieldpath)) |
| `CardinalityError(expected, actualCount)` | `.one` got 0 or >1 rows, or `.option` got >1 rows |

Invalid caller arguments (such as negative `limit`/`start`, invalid `ClientSettings` bounds, empty `Identifier`,
reserved `id`/`in`/`out` model fields, or protected variable names) throw `IllegalArgumentException` when validated (or
fail in `F` inside suspended operations such as `session.set`).

## How SurrealDB 4.0 errors are classified

`SurrealError.parseServerError` and `SurrealError.parseStatementError` inspect **only** the structured `kind`,
`details.kind`, `details.details.kind`, `code` and `cause` fields in the SurrealDB 4.0 error object — never substrings
of the human-readable `message`. Server cause chains are walked up to a hard depth limit of `SurrealError.MaxCauseDepth`
(`16`) to guard against pathological payloads.

## What is safe to log

* `Auth.toString`, `Tokens.toString` and `ClientSettings.toString` always redact passwords, bearer tokens and record
  auth parameters (`***`).
* `SurrealError.getMessage` never includes credentials or interpolated query parameter values.
* For structured alerting and logs, prefer `error.details.kind`, `error.details.detailKind`, `error.details.code` and
  `DecodingError.path.render` rather than dumping raw server payloads.
