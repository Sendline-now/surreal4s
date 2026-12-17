# Roadmap

[← back to the README](README.md)

What is deliberately not in `surreal4s` yet, and why. Nothing here is a defect — these are areas deferred until real
usage asks for them, each with a workaround today.

`sql"..."` (and `Sql.unsafeRaw` when dynamic DDL is unavoidable) covers any SurrealQL feature the typed graph or table
DSL does not model directly.

## Deferred

| | Why it is not here yet | Workaround today |
| --- | --- | --- |
| **`CHANGEFEED` / `SHOW CHANGES`** | SurrealDB 4.x change feeds have different cursor persistence, table retention and replay semantics from live queries, and deserve a dedicated resumable consumer API rather than being folded into `LiveRead`. | Run `SHOW CHANGES FOR TABLE ... SINCE ...` through `client.query` with `sql"..."`, or use `client.live` for push notifications with `ResumedAfterGap`. |
| **Compact `shaped` wire encoding (CBOR tag 57)** | `cbor.2` supports standard maps cleanly everywhere; tag 57 adds schema-table framing complexity whose real-world win should be justified by JMH measurements against real queries first. | Standard `cbor.2` encoding works with every SurrealDB 4.x endpoint. |
| **Connection pooling / multi-endpoint failover** | A single multiplexed `cbor.2` WebSocket already pipelines concurrent RPCs, isolated sessions and live streams. Pooling introduces session- and transaction-affinity routing that single-node deployments do not need. | Run one `SurrealClient` per endpoint or manage a pool of clients in application code. |
| **Additional codec bridges (`circe`, `zio-json`, `cats.data`)** | `surreal4s-codec` has zero external dependencies and covers all SurrealDB 4.0 wire types directly. Third-party JSON codecs lose CBOR-only types (`RecordId`, `Table`, `Datetime`, `Duration`, `Geometry`, `FileRef`, `u64`) unless bridged carefully. | Use `derives SurrealCodec` or map domain wrappers with `SurrealCodec.imap` / `iemap`. |
| **Embedded SurrealDB engines (`memory`, `rocksdb`, `surrealkv`)** | Embedding requires JNI/FFI and per-platform native binaries, which goes against the pure-JVM design of `surreal4s`. | Use [surrealdb.java](https://github.com/surrealdb/surrealdb.java) for embedded engines, or run SurrealDB 4.x in memory via Testcontainers for integration tests. |
| **HTTP `/rpc` and gRPC transports** | WebSocket `cbor.2` is the only transport that supports interactive transactions, isolated sessions, `query_stream` and `live` queries over one wire protocol. | Connect over `ws://` or `wss://` (`/rpc` or `/ns/.../db/.../rpc`). |

## How these land

Most additions — new query helpers, `CHANGEFEED` support, extra codec modules or new option builders — are additive and
can land in a minor release. Items that change trait signatures or enum exhaustiveness wait for a breaking release and
are documented in [COMPATIBILITY.md](COMPATIBILITY.md).

If you need one of these, open an issue describing what you are building — real usage is what schedules an item.
