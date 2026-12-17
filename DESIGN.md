# Design notes

[← back to the README](README.md)

**The decision.** Build a pure-JVM, Scala 3 SurrealDB 4.x client with zero external
dependencies in its core and codec modules. Speak SurrealDB's WebSocket RPC protocol over `java.net.http.WebSocket`
using our own `cbor.2` binary codec. Make the compiler check graph edges, traversal directions, record IDs and field
predicates without requiring a running database at compile time. Separate document models from record identities.
Provide parameterized `sql"..."` interpolation for everything outside the typed surface. Return the caller's own effect
and stream (`cats`, `zio`, `kyo`, `rapid`). Never silently drop events or replay in-flight writes across a disconnect.

## The centerpiece: a compiler-checked graph

Consider riders, machines, brands and the relations between them. Domain models carry no `id` field; record identity
lives in `RecordId[A]` and stored results come back as `Record[A](id, value)` or `EdgeRecord[From, Data, To]`.

```scala
import surreal4s.*
import surreal4s.sql.*
import surreal4s.codec.{SurrealCodec, SurrealDecoder}

final case class Rider(name: String, country: String) derives SurrealCodec
final case class Machine(model: String, cc: Int)      derives SurrealCodec
final case class Brand(name: String, country: String) derives SurrealCodec
final case class Rode(season: Int)                    derives SurrealCodec
final case class Podium(rider: String, wins: Long)    derives SurrealDecoder

val riders   = Table[Rider]("rider")
val machines = Table[Machine]("machine")
val brands   = Table[Brand]("brand")

val rode     = Edge[Rider, Rode, Machine]("rode")
val madeBy   = Edge.label[Machine, Brand]("made_by") // Edge[Machine, Edge.Empty["made_by"], Brand]

// Create vertices (Record[A] separates id from document)
val jett: F[Record[Rider]]    = client.create(riders.id("jett"), Rider("Jett Lawrence", "AU"))
val crf: F[Record[Machine]]   = client.create(machines.id("crf450"), Machine("CRF450R", 450))
val honda: F[Record[Brand]]   = client.create(brands.id("honda"), Brand("Honda", "JP"))

// Create edges — checked against Edge[From, Data, To]
val stint: F[EdgeRecord[Rider, Rode, Machine]] =
  client.relate(riders.id("jett"), rode, machines.id("crf450"), Rode(season = 2026))
val maker: F[EdgeRecord[Machine, Edge.Empty["made_by"], Brand]] =
  client.relate(machines.id("crf450"), madeBy, brands.id("honda"))

// Multi-hop typed traversal, left to right, zero raw SurrealQL
val jettMachines: F[Vector[Record[Machine]]] =
  client.select(riders.id("jett") -> rode -> machines).all

val jettBrands2026: F[Vector[Record[Brand]]] =
  client.select(riders.id("jett") -> rode.where(_.season === 2026) -> machines -> madeBy -> brands).all

// Reverse and mixed-direction traversal using a single `->` operator and `.reverse`
val hondaRiders: F[Vector[Record[Rider]]] =
  client.select(brands.id("honda") -> madeBy.reverse -> machines -> rode.reverse -> riders).all

// Edge-record reads (with `in`, `out`, and payload) and explicit deduplication
val jettStints: F[Vector[EdgeRecord[Rider, Rode, Machine]]] =
  client.select(riders.id("jett") -> rode).all

val uniqueMachines: F[Vector[Record[Machine]]] =
  client.select((riders.id("jett") -> rode -> machines).distinct).all

// Escape hatch: parameterized SurrealQL for aggregations, LET, subqueries, anything else
val podiums: S[Podium] =
  client.query[Podium](sql"SELECT name AS rider, count() AS wins FROM $riders WHERE country = $country GROUP BY name").stream

// Live changes with explicit reconnect-gap and termination events
val updates: S[LiveEvent[Machine]] =
  client.live(machines).stream
```

### Why one left-associative `->` operator with `.reverse` and `.both`

1. **`<-` is a reserved keyword in Scala** (generator arrow in `for`-comprehensions), so `def <-` does not compile.
2. **Operators with different leading characters have different precedence.** In Scala, `<` has lower precedence than
   `-`, so mixing `->` with `<~` or `<->` in one chain (`a -> e1 -> b <-> e2 <-> c`) parses with the wrong grouping.
3. **Right-associative `->:`** evaluates right-to-left, fights SurrealQL reading order, and complicates stopping at an
   edge (`jett -> rode`) or attaching inline predicates.
4. **Preventing silent fallback to `Predef.ArrowAssoc`:** Even as a member method, a `def ->` whose parameter directly
   constrains `EdgeStep[A, D, To]` is rejected when the argument's start type disagrees — and Scala then falls back to
   `Predef.ArrowAssoc`, silently turning `jett -> madeBy` into a `Tuple2` whose error only surfaces later at `select`.
   Instead, `->` accepts **any** `EdgeStep[EFrom, D, To]` (or `NodeStep[Target]`) and enforces endpoint equality via a
   `using` witness carrying `@annotation.implicitNotFound`:
   ```scala
   @annotation.implicitNotFound("this edge starts at ${EFrom}, but the path stands at ${At}")
   sealed trait EdgeMatches[At, EFrom]

   @annotation.implicitNotFound("this edge arrives at ${ETo}, but the next table is ${Target}")
   sealed trait TargetMatches[ETo, Target]
   ```
   Because the value argument always matches, `->` wins unambiguously over `Predef.ArrowAssoc`, and the type error lands
   directly on the offending hop with a domain message.

Direction lives on the edge step itself:
- `edge` traverses outgoing (`->`).
- `edge.reverse` traverses incoming (`<-`), flipping `Edge[From, Data, To]` into `EdgeStep[To, Data, From]`.
- `edge.both` traverses bidirectionally (`<->`), requiring `SymmetricEdge[From, To]` (`@annotation.implicitNotFound`
  when `From != To`).

Every chain — forward, reverse, bidirectional, or mixed — uses the single operator `->` left to right.

### Distinct identity types for payload-less edges

`Edge.label[Machine, Brand]("made_by")` does **not** use `Unit` as its payload type (which would make `RecordId[Unit]`
interchangeable across every payload-less edge table). Instead it uses `Edge.Empty[Name]` parameterized by the
singleton string literal of the edge name:

```scala
val madeBy      = Edge.label[Machine, Brand]("made_by")      // Edge[Machine, Edge.Empty["made_by"], Brand]
val sponsoredBy = Edge.label[Machine, Brand]("sponsored_by") // Edge[Machine, Edge.Empty["sponsored_by"], Brand]
```

`maker.id` has type `RecordId[Edge.Empty["made_by"]]`, which is incompatible at compile time with
`RecordId[Edge.Empty["sponsored_by"]]` while requiring zero extra boilerplate or extra type parameters on `Edge` or
`EdgeRecord`.

### What the compiler rejects

| Mistake | Why it fails to compile |
| --- | --- |
| `client.relate(crfId, rode, jettId, Rode(2026))` | `rode` expects `(RecordId[Rider], RecordId[Machine])`, not `(Machine, Rider)`. |
| `client.relate(jettId, rode, hondaId, Rode(2026))` | `hondaId` is `RecordId[Brand]`, `rode` targets `Machine`. |
| `jettId -> madeBy` | Fails directly at `madeBy`: `"this edge starts at Machine, but the path stands at Rider"` (never falls back to `ArrowAssoc`). |
| `jettId -> rode -> brands` | Fails directly at `brands`: `"this edge arrives at Machine, but the next table is Brand"`. |
| `crfId -> rode -> riders` | Fails directly at `rode`: `"this edge starts at Rider, but the path stands at Machine"` — use `rode.reverse`. |
| `rode.both` | `SymmetricEdge[Rider, Machine]` fails: `"bidirectional traversal (.both) requires an edge with identical source and target types, not Rider and Machine"`. |
| Passing `RecordId[Edge.Empty["made_by"]]` as `RecordId[Edge.Empty["sponsored_by"]]` | Distinct singleton edge tags do not unify. |
| `client.run(...)` inside `client.transaction { ... }` | `NotGiven[Transaction]` rejects `run` inside a transaction block at compile time. |
| `rode.where(_.model === "CRF")` | `model` is not a field of `Rode` (compile-time macro selector). |
| `riders.where(_.country === 42)` | Field `country` has type `String`, not `Int`. |
| `sql"SELECT * FROM $riders WHERE id = ${"rider:jett"}"` | Compiles, but binds `"rider:jett"` as a CBOR text string, never as a `RecordId`. |

### SurrealQL compilation of graph paths and duplicate semantics

Verified directly against SurrealDB 4.0.2:

- **Record-rooted path** (`jettId -> rode.where(_.season === 2026) -> machines -> madeBy -> brands`):
  ```surql
  SELECT * FROM $p0->(`rode` WHERE `season` = $p1)->`machine`->`made_by`->`brand`
  ```
  `$p0` is bound as CBOR Tag 8 `RecordId("rider", Str("jett"))`; `$p1` is bound as CBOR `Int64(2026)`. Because
  SurrealDB 4.0.2's parser rejects `$param` immediately after `->`/`<-`/`<->`, table and edge identifiers in graph
  arrows are validated (non-empty, no control characters or NUL) and backtick-escaped (`` `...` `` with `` ` `` and `\`
  escaped). Verified live on 4.0.2 to neutralize injection payloads such as `victim; REMOVE TABLE rider; --`.
- **Table-rooted path** (`riders.where(_.country === "AU") -> rode -> machines`):
  Because `SELECT * FROM $t->rode->machine` returns `[]` on SurrealDB 4.0.2, table-rooted traversals compile to:
  ```surql
  SELECT * FROM array::flatten(SELECT VALUE ->`rode`->`machine` FROM $p0 WHERE `country` = $p1)
  ```
  where `$p0` is bound as CBOR Tag 7 `Table("rider")`.
- **Consistent duplicate semantics:** Both record-rooted and table-rooted traversals **preserve duplicates** by default
  (e.g., two `rode` edges from `jett` to `crf450` yield `crf450` twice). Calling `.distinct` on any `GraphPath[A]`
  explicitly deduplicates on the server (`SELECT * FROM array::distinct(...)`) for both record-rooted and table-rooted
  paths.
- **Edge-record path** (`jettId -> rode`):
  `SELECT * FROM $p0->` `` `rode` `` — returns the edge records themselves, decoded into `EdgeRecord[Rider, Rode, Machine]`
  (`id: RecordId[Rode]`, `in: RecordId[Rider]`, `out: RecordId[Machine]`, `value: Rode`).
- **Relate** (`client.relate(jettId, rode, crfId, data)`):
  `RELATE ONLY $p0->$p1->$p2 CONTENT $p3` — all four positions (including `$p1` as Tag 7 `Table`) are pure CBOR
  parameters.
- **Unique edges:** `RELATE ... UNIQUE` on SurrealDB 4.0.2 does not prevent duplicate edges between the same `in` and
  `out` vertices, so there is no `relateUnique` helper. Enforce edge uniqueness with a schema index
  `DEFINE INDEX unique_rode ON TABLE rode FIELDS in, out UNIQUE`. Note that SurrealDB 4.0.2 reports unique-index
  violations with error kind `Internal` rather than `AlreadyExists`.
- **Missing tables on `SELECT`:** On SurrealDB 4.0.2, selecting from a table that has never been defined or written to
  returns `SurrealError.NotFound`, not an empty `Vector`. `surreal4s` surfaces that error honestly rather than turning
  `NotFound` into `Vector.empty`.

## Core domain types

| Type | Shape | Semantics |
| --- | --- | --- |
| `RecordKey` | `sealed trait`: `Str(String)`, `Int64(Long)`, `Uuid(UUID)`, `Arr(Vector[SurrealValue])`, `Obj(Vector[(String, SurrealValue)])` | Exhaustive single-record key representation matching SurrealDB 4.0's CBOR Tag 8 rules (`Obj` compares order-independently). |
| `RecordId[A]` | `final case class RecordId[A](table: String, key: RecordKey)` | Typed record identity carrying optional table `FieldNaming` (excluded from `equals`/`hashCode`). Encodes as Tag 8 `[table, key]`; decodes both array and string Tag 8 forms. Plain strings are never coerced into `RecordId`. |
| `RecordRange[A]` | `final case class RecordRange[A](table: String, start: Bound[RecordKey], end: Bound[RecordKey])` | Typed multi-record range (Tag 8 + Tag 49) for `select(range)` and `delete(range)`, separate from single-record `RecordId[A]`. |
| `Record[A]` | `final case class Record[A](id: RecordId[A], value: A)` | Stored vertex: separates identity from document payload. On decode, `id` is extracted and verified against `Table[A]`'s table name (when read via a typed `Table[A]` or `GraphPath[A]`) while the remaining fields decode `A`. |
| `EdgeRecord[From, Data, To]` | `final case class EdgeRecord[From, Data, To](id: RecordId[Data], in: RecordId[From], out: RecordId[To], value: Data)` | Stored relation: extracts `id`, `in` and `out` with verified table names and decodes the remaining fields as `Data` (`Edge.Empty[Name]` ignores extra fields cleanly). |
| `Table[A]` | `final class Table[A](name: String, naming: FieldNaming)(using SurrealCodec[A])` | Typed table handle with `.id(key)`, `.ids(id1, ...)`, `.range(start, end)`, `.where(...)`, `.field(_.x)` macro selector and `.withNaming(...)`. Rejects models declaring `"id"`. |
| `Edge[From, Data, To]` | `final class Edge[From, Data, To](name: String, naming: FieldNaming)(using SurrealCodec[Data])` | Directed typed edge between `From` and `To` carrying payload `Data`. `Edge.label[From, To](name)` creates an `Edge[From, Edge.Empty[name.type], To]`. Supports `.reverse`, `.both`, `.where(...)` (in any order) and `.field(_.x)`. Rejects data models declaring `"id"`, `"in"`, or `"out"`. |

## Public API

`SurrealClient[F[*], S[*]]`, `SurrealSession[F[*], S[*]]` and `SurrealTransaction[F[*], S[*]]` share `SurrealOps[F[*], S[*]]`
for data, graph, query and `info` operations. Connection-scoped operations (`run`, `transaction`, `live`, `liveQuery`)
live on `SurrealConnectionOps[F[*], S[*]]`, extended by `SurrealClient` and `SurrealSession` — **not** by
`SurrealTransaction`. Session-mutating RPCs (`use`, `signin`, `signup`, `authenticate`, `invalidate`, `set`, `unset`,
`reset`) live **exclusively on `SurrealSession[F, S]`** — never on the shared root `SurrealClient` — so one caller can
never silently switch namespace, database or identity underneath concurrent callers sharing the client. The root client's
namespace, database, auth and initial variables are configured immutably through `ClientSettings` (and typically via a
4.0 scoped URL such as `ws://localhost:8000/ns/app/db/main/rpc`).

### Shared operations (`SurrealOps[F[*], S[*]]`)

`client.transaction(options) { tx => ... }` passes an explicit `tx: SurrealTransaction[F, S]` (extending `SurrealOps[F, S]`)
with no implicit default context — repositories written against `SurrealOps[F, S]` compose cleanly with `client`,
`session` or `tx` and can never silently escape an active transaction.

| Group | Operation | Return type | Wire / SurrealQL |
| --- | --- | --- | --- |
| **Typed reads** | `select[A](table: Table[A])` | `TableRead[F, S, A]` | `SELECT * FROM $p0 ...` (`.where`, `.orderBy`, `.limit`, `.start`, `.pagedStream`, terminals returning `Record[A]`). Raises `NotFound` if table does not exist yet. |
| | `select[A](id: RecordId[A])` | `F[Option[Record[A]]]` | `SELECT * FROM ONLY $p0` (`NONE` -> `None`, honors table `FieldNaming` carried on `id`) |
| | `select[A](range: RecordRange[A])` | `Read[F, S, Record[A]]` | `SELECT * FROM $p0` (Tag 8 + Tag 49 range) |
| | `select[A](path: GraphPath[A])` | `Read[F, S, Record[A]]` | Graph traversal SQL above (preserves duplicates unless `.distinct`; supports `.orderBy`, `.limit`, `.start`) |
| | `select[From, D, To](edges: EdgePath[From, D, To])` | `Read[F, S, EdgeRecord[From, D, To]]` | Edge traversal SQL above |
| **Typed writes** | `create[A](table: Table[A], value: A)` | `F[Record[A]]` | `CREATE ONLY $p0 CONTENT $p1` |
| | `create[A](id: RecordId[A], value: A)` | `F[Record[A]]` | `CREATE ONLY $p0 CONTENT $p1` |
| | `insert[A](table: Table[A], values: Seq[A])` | `F[Vector[Record[A]]]` | `INSERT INTO $p0 $p1` (empty input -> `F.pure(Vector.empty)` with no RPC) |
| | `update[A](id: RecordId[A], value: A)` | `F[Option[Record[A]]]` | `UPDATE ONLY $p0 CONTENT $p1` (`NONE` -> `None`) |
| | `patch[A](id: RecordId[A], update: Update[A])` | `F[Option[Record[A]]]` | `UPDATE ONLY $p0 SET ...` (field-level `set`, `setNull`, `unset`, `inc`, `append`) |
| | `upsert[A](id: RecordId[A], value: A)` | `F[Record[A]]` | `UPSERT ONLY $p0 CONTENT $p1` |
| | `delete[A](id: RecordId[A])` | `F[Option[Record[A]]]` | `DELETE ONLY $p0 RETURN BEFORE` (`NONE` -> `None`) |
| | `delete[A](range: RecordRange[A])` | `F[Vector[Record[A]]]` | `DELETE $p0 RETURN BEFORE` |
| | `deleteAll[A](table: Table[A])` | `F[Unit]` | `DELETE $p0 RETURN NONE` (raises `NotFound` if table does not exist) |
| **Graph edges** | `relate[From, D, To](from, edge, to, data)` | `F[EdgeRecord[From, D, To]]` | `RELATE ONLY $p0->$p1->$p2 CONTENT $p3` |
| | `relate[From, N <: String & Singleton, To](from, edge: Edge[From, Edge.Empty[N], To], to)` | `F[EdgeRecord[From, Edge.Empty[N], To]]` | `RELATE ONLY $p0->$p1->$p2` |
| | `unrelate[From, D, To](from, edge, to)` | `F[Unit]` | `DELETE $p0->` `` `edge` `` ` WHERE out = $p1 RETURN NONE` |
| **Raw SurrealQL** | `query[A](sql: Sql)(using SurrealDecoder[A])` | `Read[F, S, A]` | `query` RPC (or `query_stream` via `.provisionalStream`) |
| | `execute(sql: Sql)` | `F[Unit]` | `query` RPC; checks every statement `status == "OK"` |
| | `queryRaw(sql: Sql)` | `F[Vector[StatementResult]]` | `query` RPC; returns every statement's raw `Either[ServerError, SurrealValue]` and timing |
| | `run[A](function: String, args: SurrealValue*)(using SurrealDecoder[A])` | `F[A]` | Direct `run` RPC on `SurrealConnectionOps` only (**not exposed on `SurrealTransaction`** because SurrealDB ignores `txn` on `run` RPC; inside a transaction use `tx.query(sql"RETURN fn::...($arg)")`). |
| **Transactions** | `transaction[A](options = TransactionOptions.default)(body: SurrealTransaction[F, S] => F[A])` | `F[A]` | `begin` -> `body(tx)` -> uncancelable `commit` on `Succeeded`; `cancel` on `Errored` or body `Canceled`. Opt-in retry on `TransactionConflict`. |
| **Live queries** | `live[A](table: Table[A])` / `live[A](q: TableQuery[A])` | `LiveRead[F, S, A]` | `LIVE SELECT * FROM ...` with `.stream: S[LiveEvent[A]]` and `.diffStream: S[LiveDiffEvent]`. Note: with a `WHERE` filter, SurrealDB emits no notification when a record stops matching the predicate. |
| | `liveQuery[A](sql: Sql)(using SurrealDecoder[A])` | `LiveRead[F, S, A]` | Arbitrary `LIVE SELECT` returning `S[LiveEvent[A]]` |
| **Read-only info** | `info[A](using SurrealDecoder[A])` | `F[Option[A]]` | `info` RPC (`NONE` -> `None`) |

### Root client (`SurrealClient[F, S]`) vs isolated sessions (`SurrealSession[F, S]`)

- **`SurrealClient[F, S]`** (immutable connection-level namespace/db/auth from `ClientSettings`):
  - `withSession[A](clone: Boolean = false)(body: SurrealSession[F, S] => F[A]): F[A]` — calls `attach` with a fresh
    client-chosen UUID v4 (optionally cloning root `use`/auth/`set` state), runs `body`, and guarantees `detach` on
    every exit (`Succeeded`, `Errored`, `Canceled`).
  - `version: F[ServerVersion]`, `ping: F[Boolean]`, `pingOrRaise(timeout): F[Unit]`, `close: F[Unit]`.
- **`SurrealSession[F, S]`** (extends `SurrealOps[F, S]`, isolated server-side session UUID):
  - `use(namespace: Option[String], database: Option[String]): F[Unit]`
  - `signin(auth: Auth): F[Tokens]` / `signup(auth: RecordAuth): F[Tokens]` / `authenticate(token: String): F[Unit]` /
    `invalidate: F[Unit]`
  - `set[A](name: String, value: A)(using SurrealEncoder[A]): F[Unit]` / `unset(name: String): F[Unit]` (rejects
    protected names `access`, `auth`, `token`, `session` locally)
  - `reset: F[Unit]`

### `Read[F, S, A]` terminals and provisional streaming

Every `Read[F, S, A]` is an immutable, cold, reusable description (supports `.withOptions(QueryOptions)` and
`.withNaming(FieldNaming)`).

| Terminal | Wire RPC | Result | Semantics and limits |
| --- | --- | --- | --- |
| `all` | `query` | `F[Vector[A]]` | Buffered, atomic. Checks every statement `status == "OK"` before decoding. Subject to `maxMessageBytes` (default 16 MiB). |
| `one` | `query` | `F[A]` | Exactly one row; 0 or >= 2 fails with `CardinalityError`. |
| `option` | `query` | `F[Option[A]]` | Zero or one row; >= 2 fails with `CardinalityError`. |
| `first` | `query` | `F[Option[A]]` | First row if any; does not check for extra rows. |
| `value` | `query` | `F[A]` | Decodes the last statement's raw CBOR value directly via `SurrealDecoder[A]` without array-as-rows unwrapping. |
| `stream` | `query` | `S[A]` | **Safe default stream:** reads the full buffered `query` response into memory (subject to `maxMessageBytes`, default 16 MiB), verifies full statement completion, then emits rows into `S[A]`. Never emits retractable provisional rows. |
| `pagedStream` (`TableRead`) | `query` (keyset pages) | `S[Record[A]]` | **True-backpressure large-table stream:** lazily fetches committed pages via `WHERE id > $lastId ORDER BY id ASC LIMIT $pageSize`. Constant memory, zero `SlowConsumer`, zero `MessageTooLarge`, zero provisional rows. |
| `provisionalStream` | `query_stream` | `S[A]` | **Explicit incremental stream:** emits rows/values for the final statement as frames arrive with bounded client memory (`StreamBufferOptions`). Rows are **provisional** until clean stream completion; if `finished` or `end` fails after rows were emitted, fails with `SurrealError.StreamRetracted(emittedRows, serverError)`. Early stop or cancellation sends `query_cancel(requestId)`. |

### Live query events (`LiveEvent[A]`)

```scala
enum LiveEvent[A]:
  case Created(record: Record[A])
  case Updated(record: Record[A])
  case Deleted(id: RecordId[A], previous: Option[A])
  case DecodeFailed(action: String, recordId: Option[RecordId[A]], error: DecodingError)
  case ResumedAfterGap(liveQueryId: UUID, cause: Throwable)
  case Killed(liveQueryId: UUID)
```

- `action = "CREATE"` / `"UPDATE"` / `"DELETE"` decode into `Created` / `Updated` / `Deleted`. If a `CREATE` or
  `UPDATE` payload fails to decode into `A`, `LiveEvent.DecodeFailed` is emitted with the record ID and `DecodingError`
  without terminating the stream.
- `action = "KILLED"` (table dropped, permissions revoked, or external `KILL`) emits `LiveEvent.Killed(id)` and
  **terminates the stream cleanly** — it is never re-registered on reconnect.
- `action = "ERROR"` **terminates the stream with a `SurrealError`** carrying the server's error payload rather than
  hanging silently.
- On WebSocket reconnect, managed subscriptions re-register under a fresh UUID and emit
  `LiveEvent.ResumedAfterGap(newId, cause)` so consumers are explicitly told that changes during the disconnect were
  not delivered.
- With a `WHERE` clause (`live(table.where(...))`), SurrealDB does **not** emit an event when a record is updated such
  that it no longer matches the predicate; callers that must observe records leaving a filter should subscribe without
  that predicate and filter downstream.

### Parameterized `sql"..."` interpolation

The rules:

- `sql"..."` is a Scala 3 macro requiring a compile-time literal `StringContext`.
- Spliced values require `SurrealEncoder[A]` and bind as `$s4s_0`, `$s4s_1`, ... in the `vars` CBOR map.
- Splicing a `String` **always** binds a CBOR text parameter, never raw SQL text.
- Splicing a `Table[A]` binds CBOR Tag 7 `Table(name)`; splicing a `RecordId[A]` binds CBOR Tag 8 `RecordId(table, key)`.
- Splicing a `Field[A, B]` renders its validated, backtick-escaped stored field path.
- Splicing a `Predicate[A]` or nested `Sql` flattens its SQL fragments and merges its bindings with fresh non-colliding
  parameter names.
- `Sql.unsafeRaw(text)` is the sole raw-SQL escape hatch, explicitly marked `unsafe = true` through composition and
  surfaced to `Observer`.
- A static lexer guard rejects parameter holes inside string literals or comments and rejects protected parameter names.

## Codecs and SurrealDB 4.0 types (`surreal4s-codec`)

Zero dependencies, pure Scala 3, built directly on our RFC 8949 + `cbor.2` binary reader/writer:

1. **Direct byte-level decoding & encoding:** `SurrealDecoder[A]` reads directly from `CborReader` and `SurrealEncoder[A]`
   writes directly to `CborWriter` — no mandatory intermediate `SurrealValue` AST allocation on the hot path (while
   `SurrealValue` remains available for dynamic documents, `queryRaw`, and `cbor.yaml`/`cbor2.yaml` vector conformance).
2. **Explicit derivation only:** `derives SurrealEncoder`, `derives SurrealDecoder`, `derives SurrealCodec` via
   `Mirror.Of` + `inline` (supporting case classes with default parameter values, parameterless `enum`s and
   `"_type"`-discriminated `sealed trait` ADTs, including recursive ADTs). No global codec registry, no runtime
   reflection, no silent auto-derivation. Codec-local `FieldNaming` (`identity`, `snakeCase`, `kebabCase`, `overrides`).
3. **`NONE`, `NULL` and `Option[A]`:**
   - `Option[A] = None` omits the field when encoding a case class, and encodes Tag 6 `NONE` when used as a standalone
     value (parameter, array element).
   - `Nullable[A]` (`enum`: `Value(a)`, `Null`, `None`) is provided for callers who must explicitly write or distinguish
     CBOR `null` (`NULL`), Tag 6 (`NONE`) and a value.
   - `Option[A]` on decode reads absent field, Tag 6 `NONE` and untagged `null` as `None`.
4. **Full SurrealDB 4.0 type coverage:**
   - Standard JVM/Scala mappings: `Boolean`, `Byte` (`i8` checked), `Short` (`i16` checked), `Int` (`i32` / checked `int`),
     `Long` (`int`), `Float` (`f32` / strict narrowing check), `Double` (`float` with lossless widening from ints and
     decimals), `String`, `Array[Byte]`, `UUID` (Tag 37), `FiniteDuration` / `java.time.Duration` (Tag 14),
     `Instant` (Tag 12, full nanosecond precision), `LocalDate` (Tag 100), `LocalTime` (Tag 189; rejects `24:00:00` cleanly
     with guidance to use `SurrealTime`), `LocalDateTime` (Tag 190), `BigDecimal` (Tag 10 if within 96-bit / scale <= 28,
     else Tag 192 `bigdecimal`), `BigInt` (ints, Tags 180–186, RFC 8949 Tag 2/3, or whole-number Tag 10/192 decimal),
     `Vector`/`List` (array), `Set` (Tag 56).
   - Dedicated wrapper/ADT types for lossless 4.0 fidelity: `U8`, `U16`, `U32`, `U64`, `F16`, `SurrealDate` (includes
     `Infinity`/`NegInfinity`), `SurrealTime` (includes `24:00:00`), `SurrealTimestamp` (includes infinities),
     `SurrealInterval(months: Int, days: Int, micros: Long)`, `SurrealDuration` (unsigned `[u64, u32]` nanos),
     `SurrealDecimal` (strict 96-bit / scale <= 28), `SurrealBigDecimal` (pre-scanned <= 147,455 significant digits,
     scale <= 294,910), `SurrealRegex`, `SurrealRange[A]`, `FileRef`, `Geometry` (tags 88–94).
5. **Strict range checking & unknown-tag isolation:**
   - Decoding a number out of target range fails with `DecodingError.NumericOverflow(path, observed, targetType)`.
   - Encountering an unknown CBOR tag in an object field skips its payload item cleanly so frame alignment is preserved,
     and fails only that field with `DecodingError.UnknownTag(path, tag)` (if the field is unreferenced by a projection,
     skipping it succeeds cleanly).

## Connection, state and streaming architecture

### Transport state machine

- **Primary configuration with 4.0 scoped URLs:**
  ```scala
  val settings = ClientSettings
    .of("ws://localhost:8000/ns/app/db/main/rpc")
    .withRootAuth("root", "root")
  ```
  `.withNamespace(...)` and `.withDatabase(...)` remain available for unscoped `/rpc` endpoints.
- **Connection lifecycle:** `Connecting` -> `Handshaking` (verify `ws.getSubprotocol() == "cbor.2"` + `version` RPC is
  `4.x` + apply configured `use` if unscoped + authenticate + apply configured initial variables) -> `Ready` ->
  `Reconnecting` (exponential backoff with jitter, if enabled) -> `Closing` -> `Closed`.
- **Single-writer queue:** `java.net.http.WebSocket.sendBinary` calls are serialized through an iterative lock-free
  trampoline (immune to `StackOverflowError` under deep synchronous completions); each outbound item transitions
  `Queued -> Writing -> InFlight`, and encoded requests exceeding `maxMessageBytes` are rejected before queuing.
  - Failure while `Queued` -> `SurrealError.NotSent` (safe to retry; expired queued items are removed from `writeQueue`).
  - Client timeout while `Writing` or `InFlight` -> `SurrealError.RequestTimedOut` (server keeps executing).
  - Socket drop while `Writing` or `InFlight` -> `SurrealError.OutcomeUnknown` (never automatically retried).
- **Fragmented inbound framing & isolated `MessageTooLarge`:**
  `onBinary(ws, data, last)` accumulates chunks up to `maxMessageBytes` (default 16 MiB, configurable up to 128 MiB).
  When a message exceeds `maxMessageBytes`, the reader **does not abort the WebSocket**:
  1. In SurrealDB's canonical CBOR maps (keys sorted alphabetically), `"id"` precedes `"result"`, so the request ID is
     already present in the buffered prefix.
  2. The reader extracts that `"id"` from the prefix, frees the large buffer, enters a discard state that drains and
     drops remaining fragments of that message until `last == true`, and fails **only** the matching request or stream
     with `SurrealError.MessageTooLarge(receivedBytes, maxMessageBytes)`.
  3. Concurrent sibling requests, writes and live subscriptions on the same socket stay completely unaffected. The
     socket is aborted only if the prefix does not contain a decodable `"id"` (e.g., an oversized unsolicited frame or
     corrupt header) or if total discarded bytes for a single message exceed the server's 128 MiB safety ceiling.
- **Keepalive & half-open detection:** Periodic `ping` RPC (default 30 s) with a `pongTimeout` (default 10 s); missing
  pong aborts the socket and triggers reconnect.
- **State restoration on reconnect:** On a new WebSocket generation, before opening `Ready` to callers:
  1. Re-verify `cbor.2` subprotocol and `4.x` server version.
  2. Restore root `use` (if unscoped), re-authenticate (non-expired cached token -> `refresh` RPC -> credential
     provider), replay configured root variables.
  3. Re-attach open `SurrealSession`s (`attach` with their UUIDs) and restore each session's `use`, auth and `set` vars;
     failures on one session are isolated so they fail only that session without blocking root reconnect.
  4. Re-register managed live subscriptions, emit `ObserverEvent.LiveGap(oldId, newId)` and emit
     `LiveEvent.ResumedAfterGap(newId, cause)` on each stream.
  5. Open transactions from the previous connection generation are marked aborted — never re-opened.
- **Proactive JWT renewal:** On `signin`/`signup`/`authenticate`/`refresh` (root and sessions), decode JWT `exp` (if
  present) and schedule renewal `expiryMargin` before expiry (or 75% of remaining lifetime for short tokens, stopping if
  a static token's `exp` does not advance) using `refresh` RPC or credentials. Serialized per session so concurrent
  renewals never race on single-use refresh tokens.
- **Bounded per-stream buffers & slow consumers:** Every `provisionalStream` and `live` subscription owns a bounded
  FIFO queue (default 256 items, configurable via `StreamBufferOptions`). The WebSocket callback thread uses non-blocking
  `offer`; on overflow it marks *only that stream* failed with `SurrealError.SlowConsumer` and enqueues `query_cancel` /
  `kill`, never stalling the socket or affecting sibling requests.
- **Bounded in-flight live notification buffer:** Unsolicited live notifications arriving while a `live` / `LIVE SELECT`
  open or reconnect restore is in flight are compacted and held in a bounded per-UUID buffer (default 1,024 entries,
  capped at 64 pending UUIDs, cleared once all opens finish or on disconnect) and drained in FIFO order as soon as the
  subscriber attaches. Notifications for unknown UUIDs when no open is in flight are dropped immediately.

### Runtime abstraction (`Effect[F]` and `StreamBridge[F, S]`)

As in `mongo4s`, `core` defines three minimal traits with zero external dependencies:

- `Effect[F[*]]`: `pure`, `delay`, `map`, `flatMap`, `raiseError`, `handleErrorWith`, `guaranteeCase` (`ExitCase`:
  `Succeeded`, `Errored`, `Canceled`), `sleep`, `monotonic`, `race`, `fromFuture` (cancelable `CompletableFuture`
  integration with `cancel(true)` on fiber cancellation), and atomic `bracketCase`.
- `StreamBridge[F[*], S[*]]`:
  - `unfoldChunks[R, A](acquire: F[R])(release: (R, ExitCase) => F[Unit])(pull: R => F[Option[Vector[A]]])(using Streamable[S, A]): S[A]`
  - `fromVector[A](values: F[Vector[A]])(using Streamable[S, A]): S[A]`
  Because `pull` awaits our bounded async queue via `Effect.fromFuture` and completes as soon as >= 1 item arrives (never
  waiting to fill a 256-item chunk), live streams deliver immediately on fs2, ZIO Stream, Kyo Stream and rapid Stream —
  avoiding the Reactive-Streams `fromPublisher` chunk-fill trap completely.
- `Streamable[S[*], A]`: marker evidence for `cats`/`zio`/`rapid`; carries `kyo.Tag` witnesses at concrete call sites
  for `kyo` (matching `mongo4s-kyo`).

| Runtime module | Effect `F` | Stream `S` | Client factory |
| --- | --- | --- | --- |
| `surreal4s-cats` | `F[*]: Async` | `fs2.Stream[F, A]` | `SurrealClientResource.apply[F](settings): Resource[F, SurrealClient[F, CatsStream[F]]]` |
| `surreal4s-zio` | `zio.Task` | `ZStream[Any, Throwable, A]` | `SurrealClientResource.apply(settings): ZIO[Scope, Throwable, SurrealClient[Task, ZioStream]]` |
| `surreal4s-kyo` | `KIO[A] = A < (Async & Abort[Throwable])` | `KStream[A]` | `SurrealClientResource.apply(settings): SurrealClient[KIO, KStream] < (Scope & Async & Abort[Throwable])` |
| `surreal4s-rapid` | `rapid.Task` | `rapid.Stream[A]` | `SurrealClientResource.apply(settings)(use)` |

## Error model

All library errors extend `sealed abstract class SurrealError(message: String, cause: Throwable = null) extends RuntimeException(message, cause)`.
Standard `getMessage` and `toString` never contain passwords, bearer tokens, refresh tokens, raw SQL literals or bound
parameter values.

```
SurrealError
├── ServerError (carries ServerErrorDetails: kind, detailKind, code, serverMessage, serverCause)
│   ├── TransactionConflict        (Query / TransactionConflict — retryable when opted in)
│   ├── QueryTimedOut              (Query / TimedOut)
│   ├── QueryCancelled             (Query / Cancelled)
│   ├── QueryNotExecuted           (Query / NotExecuted)
│   ├── StatementFailed            (multi-statement failure: rootCause + all (index, ServerError))
│   ├── TokenExpired               (NotAllowed / Auth / TokenExpired)
│   ├── SessionExpired             (NotAllowed / Auth / SessionExpired)
│   ├── AuthenticationFailed       (other NotAllowed / Auth / *)
│   ├── PermissionDenied           (NotAllowed: permissions, denied RPC/function/target)
│   ├── NotFound                   (NotFound: Table | Record | Session | Namespace | Database | Method)
│   ├── AlreadyExists              (AlreadyExists: Table | Record | Session | Namespace | Database)
│   ├── ValidationFailed           (Validation: Parse | InvalidRequest | InvalidParams | ...)
│   ├── ConfigurationError         (Configuration: LiveQueryNotSupported | ...)
│   ├── Thrown                     (SurrealQL THROW)
│   ├── SerializationError         (Serialization / Deserialization)
│   └── ServerInternal             (Internal, Context, or unknown future kind — preserves raw kind)
├── ConnectionFailed               (TCP / TLS / WebSocket upgrade failure before send)
├── UnsupportedServerVersion       (server version is not 4.x)
├── UnsupportedSubprotocol         (server did not negotiate `cbor.2`)
├── NotSent                        (failed locally before bytes reached the socket — safe to retry)
├── RequestTimedOut                (client-side timeout after send — server may still complete the request)
├── OutcomeUnknown                 (connection lost after send — DO NOT blindly retry writes)
├── TransactionAborted             (connection lost mid-txn, already finalized, or wrong session)
├── MessageTooLarge                (frame exceeded configured maxMessageBytes; isolated per request when `id` is decoded)
├── ProtocolViolation              (corrupt envelope, bad frame sequence, statement-count mismatch)
├── StreamRetracted                (query_stream failed after emitting provisional rows; carries emittedRows)
├── SlowConsumer                   (per-stream bounded queue overflowed; only this stream stopped)
├── LiveQueryFailed                (server emitted live notification with action `ERROR`)
├── DecodingFailed                 (wraps DecodingError: fieldPath, NumericOverflow, UnknownTag, TypeMismatch, MissingField, MalformedCbor)
└── CardinalityError               (one got 0 or >1 rows; option got >1 rows)
```

Error classification branches strictly on wire `kind` and nested `details.kind` (falling back to legacy numeric `code`
only if `kind` is absent; never matching `message` text). Walk `cause` chains with a hard depth limit (16).
Finalizer failures (e.g. `cancel` failing after a transaction body threw) are attached via `addSuppressed` so the
primary error is never masked.

## Modules and build layout

```mermaid
flowchart LR
    cats & zio & kyo & rapid --> core
    core --> codec
    testkit --> core
    examples --> core & cats & zio & kyo & rapid & testkit
    it --> core & cats & zio & kyo & rapid & testkit
    benchmarks --> codec
    clientBenchmarks --> benchmarks & cats & zio & kyo & rapid
```

| sbt ID | Directory | Artifact | External runtime deps | Responsibility |
| --- | --- | --- | --- | --- |
| `codec` | `codec` | `surreal4s-codec` | **none** | Hand-rolled `cbor.2` reader/writer, 4.0 scalar/temporal/geo types, `RecordId`/`Record`/`EdgeRecord`, `SurrealEncoder`/`SurrealDecoder`/`SurrealCodec`, `Mirror` derivation, `FieldNaming`, vendored `cbor.yaml`/`cbor2.yaml` vector tests |
| `core` | `core` | `surreal4s-core` | **none** | `SurrealClient`/`SurrealSession`/`SurrealTransaction`/`SurrealOps`, `Table`/`Edge`/`GraphPath`/`Field`/`Predicate`/`Update`, `sql"..."` macro, `Read`/`LiveRead`/`LiveEvent`, `RetryPolicy`, `SurrealError`, `Effect`/`StreamBridge`/`Streamable`/`Observer`, JDK `WebSocket` `cbor.2` transport |
| `cats` | `runtime/cats` | `surreal4s-cats` | `cats-effect`, `fs2-core` | `CatsInstances`, `SurrealClientResource` |
| `zio` | `runtime/zio` | `surreal4s-zio` | `zio`, `zio-streams` | `ZioInstances`, `SurrealClientResource` |
| `kyo` | `runtime/kyo` | `surreal4s-kyo` | `kyo-core` | `KyoInstances` (`Tag`-carrying `Streamable`), `SurrealClientResource` |
| `rapid` | `runtime/rapid` | `surreal4s-rapid` | `rapid-core` | `RapidInstances`, `SurrealClientResource` |
| `testkit` | `testkit` | `surreal4s-testkit` | **none** (scalatest in test) | Scripted `Transport` peer, `RecordingObserver`, shared runtime laws, `FaultProxy` TCP disconnector |
| `examples` | `examples` | unpublished | — | Compile-checked rider -> machine -> brand graph, transactions, live queries across all 4 runtimes |
| `it` | `it` | unpublished | `testcontainers`, `cats-effect-testing` | Scala 3.10.1 consumer build against real `surrealdb/surrealdb:v4.0.2` via Testcontainers + `FaultProxy` (serialized: `fork := true`, `parallelExecution := false`, zero skipped/canceled tests) |
| `benchmarks` | `benchmarks` | unpublished | `sbt-jmh`, `borer` | JMH suite: the CBOR codec next to `borer` |
| `clientBenchmarks` | `benchmarks/client` | unpublished | `sbt-jmh`, the official Java SDK | JMH suite: the clients on a live server, outside CI |
| `root`, `runtime` | `.`, `runtime` | unpublished | — | Build aggregates |

Build policy mirrors `mongo4s`: `organization := "now.sendline"`, `scalaVersion := "3.9.0"`
(`it` on `"3.10.1"`), `sbt.version=2.1.2`, `-java-output-version 17`, `-Werror`, `-Xcheck-macros`, `-Wunused:all`,
`-Wvalue-discard`, `-Wshadow:all`, `-Winfer-union`, JDK 25+ build check in `Global / onLoad`, `scalafmt` 3.11.5, MiMa,
GitHub Actions CI (unit + scalafmt on push/PR; manual `workflow_dispatch` for Docker `it`).

## Rejected alternatives

- **gRPC.** On SurrealDB 4.0.2 it widens 14 of the 15 value types new in 4.0, reports a transaction conflict as plain
  text, has no isolation or read-only options, and limits a message to 4 MiB. It also adds about 19 MiB of jars.
- **HTTP `/rpc`.** It has no interactive transactions, live queries or `query_stream`.
- **`borer-core` as the codec.** It replaces malformed UTF-8 in split text chunks instead of rejecting it, which fails
  one of the official vectors, and it would be the only dependency of the codec module.

## Verification and boundaries

### Mandatory fault-injection matrix (`it` + `testkit`)

Every bad-weather scenario is verified against a real SurrealDB 4.0.2 container behind `FaultProxy`:

- TCP `RST` mid-query -> `OutcomeUnknown` (no silent replay, zero duplicate writes on reconnect).
- TCP `RST` mid-transaction -> server rollback confirmed, `TransactionAborted` on any further call, `OutcomeUnknown` if
  drop occurs during `commit`.
- Fiber cancellation during transaction body -> `cancel` sent, transaction not committed (once body finishes and
  `commit` begins, `commit` runs uncancelably to server reply).
- TCP `RST` mid-live-query -> reconnect, re-register, explicit `LiveEvent.ResumedAfterGap`, subsequent writes delivered.
- Live query `KILLED` (table dropped) -> emits `LiveEvent.Killed` and completes cleanly; `ERROR` -> fails stream with
  `LiveQueryFailed`.
- Early live notification arriving before `live` RPC reply -> buffered and delivered in order, zero loss.
- Slow consumer on one `provisionalStream` or `live` stream -> fails *only* that stream with `SlowConsumer`, sends
  `query_cancel`/`kill`, concurrent queries on the same socket keep succeeding.
- `query_stream` error at `finished`/`end` after emitting rows -> fails with `StreamRetracted(emittedRows, err)`.
- Early stop (`take(n)`) / cancellation on `provisionalStream` or `live` -> server receives `query_cancel` / `kill`.
- Expired token (`FOR TOKEN`) on reconnect and expired session (`FOR SESSION`) mid-connection -> proactive renewal or
  typed `TokenExpired`/`SessionExpired`.
- Inbound response exceeding `maxMessageBytes` -> isolated `MessageTooLarge` for the offending request only, sibling
  in-flight requests on the same socket succeed cleanly.
- Real concurrent transaction conflict -> typed `TransactionConflict` (no retry by default; succeeds with opt-in
  `RetryPolicy`).
- Positive and negative compile tests (`scala.compiletime.testing.typeChecks`) proving invalid edges, reversed hops,
  wrong `RecordId` types, mismatched `Edge.Empty[Name]` IDs, `run` inside `transaction`, and bad field selectors fail to
  compile at the offending step.

### Deliberately out of scope

- Pre-4.0 or 5.x servers (rejected at handshake with `UnsupportedServerVersion`).
- `CHANGEFEED` / `SHOW CHANGES` reader (deferred; when it is added, note that SurrealDB 4.0.2 requires an
  escaped identifier rather than `$param` after `SHOW CHANGES FOR TABLE`).
- Embedded database (`memory://`, `surrealkv://`), JNI, ORM, schema migrations, GraphQL, PostgreSQL/MySQL dialects,
  HTTP `/rpc` transport, gRPC transport, `shaped` (tag 57) compression, and a full SurrealQL AST/DSL.
- Evaluating SurrealQL inside `testkit` (fake scripts wire frames; real SurrealQL semantics are tested against real
  SurrealDB 4.0.2 in `it`).
