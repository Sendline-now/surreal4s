# surreal4s guides

[← back to the README](../README.md)

Each guide starts with a working example and then lists the details and sharp edges. Read
[Getting started](getting-started.md) first; the rest can be read in any order.

## Start here

| Guide | Read it when you want to |
| --- | --- |
| [Getting started](getting-started.md) | install the library, walk through the quick start, or switch runtimes |
| [Coming from the Java SDK](coming-from-surrealdb-java.md) | move a service from `com.surrealdb:surrealdb`, with both programs side by side and the codecs for stored dates |
| [Connecting](connecting.md) | configure `ClientSettings`, scoped URLs, auth providers, TLS, reconnects, health checks and `Observer` |

## Queries and graph

| Guide | Read it when you want to |
| --- | --- |
| [Graph traversals](graph.md) | model `Edge` and `Edge.label`, traverse with `->`, `.reverse`, `.both`, `.where` and `.distinct`, or `relate` records |
| [Tables and updates](tables-and-updates.md) | run CRUD, build `Field`s, `Predicate`s, `Sort`s and `Update`s, or tune `TableRead` |
| [Parameterized SurrealQL](sql.md) | write `sql"..."` queries, understand `SqlGuard` and `Sql.unsafeRaw`, inspect `queryRaw`, or call `client.run` |

## Transactions, sessions and live data

| Guide | Read it when you want to |
| --- | --- |
| [Transactions and sessions](transactions-and-sessions.md) | run generation-pinned transactions, opt into conflict retries, or isolate session state with `withSession` |
| [Streaming and live queries](streaming-and-live.md) | choose between `.stream` and `.provisionalStream`, handle `StreamRetracted`, or consume `client.live` and `diffStream` |

## Codecs, runtimes and errors

| Guide | Read it when you want to |
| --- | --- |
| [CBOR codecs](codecs.md) | derive or write a `SurrealCodec`, work with SurrealDB 4.0 types, rename fields, or tell `Option` from `Nullable` |
| [Runtimes](runtimes.md) | compare `cats`, `zio`, `kyo`, `rapid` and `ox`, acquire the client in each, or write a runtime backend |
| [Errors](errors.md) | match on `SurrealError`, tell `NotSent` from `OutcomeUnknown`, or read `DecodingError` paths |
| [Testing](testing.md) | unit-test with `ScriptedTransport`, `RecordingObserver` and `FaultProxy`, or run the `it/` suite |

## Other documents

* [CHANGELOG.md](../CHANGELOG.md): notable changes per release.
* [COMPATIBILITY.md](../COMPATIBILITY.md): binary compatibility rules and Scala/Java/SurrealDB versions.
* [DESIGN.md](../DESIGN.md): why the API and transport have the shape they have.
* [BENCHMARKS.md](../BENCHMARKS.md): `surreal4s` next to the official Java SDK, its codec next to `borer`, and the runtimes.
* [ROADMAP.md](../ROADMAP.md): what is deliberately left out for now.
* [examples/](../examples/src/main/scala/surreal4s/examples): runnable applications for all five runtimes, and
  [`ReadmeSnippets.scala`](../examples/src/main/scala/surreal4s/examples/ReadmeSnippets.scala), which compiles the
  snippets shown across these guides.
