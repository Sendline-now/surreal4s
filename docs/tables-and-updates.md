# Tables and updates

[← back to the README](../README.md) · [all guides](README.md)

CRUD operations, typed fields, record ranges, predicates, sorting, pagination and partial updates over `Table[A]` and
`RecordId[A]`.

```scala
import surreal4s.*
import surreal4s.codec.SurrealCodec

final case class Machine(model: String, cc: Int, tags: Vector[String]) derives SurrealCodec

val machines = Table[Machine]("machine")
val cc       = machines.field(_.cc)
val tags     = machines.field(_.tags)

for
  crf     <- client.create(machines.id("crf450"), Machine("CRF450R", 450, Vector("mx")))
  updated <- client.patch(crf.id, cc.inc(1) ++ tags.append("factory"))
  bigOnes <- client.select(machines).where(_.cc >= 450).orderBy(cc.desc).limit(10).all
yield (updated, bigOnes)
```

* [Tables, record IDs and ranges](#tables-record-ids-and-ranges)
* [CRUD operations](#crud-operations)
* [Fields](#fields)
* [Predicates and `.where(...)`](#predicates-and-where)
* [Table reads, sorting and pagination](#table-reads-sorting-and-pagination)
* [Partial updates (`Update`)](#partial-updates-update)
* [Missing tables](#missing-tables)

## Tables, record IDs and ranges

`Table[A](name, naming = FieldNaming.default)` carries the table name, its `FieldNaming`, and its `SurrealCodec[A]`.
Declaring a reserved `"id"` field on `A` throws `IllegalArgumentException` when constructing `Table[A]` (SurrealDB IDs
live on `Record[A].id`, not inside the model).

```scala
val riders      = Table[Rider]("rider")
val snakeRiders = riders.withNaming(FieldNaming.snakeCase)

val byString: RecordId[Rider]   = snakeRiders.id("jett")
val byLong: RecordId[Rider]     = riders.id(42L)
val byInt: RecordId[Rider]      = riders.id(42)
val byUuid: RecordId[Rider]     = riders.id(java.util.UUID.randomUUID())
val byKey: RecordId[Rider]      = riders.id(RecordKey.Arr(Vector(SurrealValue.Str("au"), SurrealValue.Int64(1L))))
val range: RecordRange[Rider]   = riders.range(Bound.Included(RecordKey.Str("a")), Bound.Excluded(RecordKey.Str("m")))
```

* `RecordId[A]` constructed via `table.id(...)` (or decoded from `table`) carries the table's `FieldNaming`, so
  ID-based calls (`create(id, v)`, `select(id)`, `update(id, v)`, `patch(id, u)`, `upsert(id, v)`, `delete(id)`) use
  the table's naming automatically without affecting `RecordId.equals` or `hashCode`.
* `RecordId[A]` is invariant in `A`. Passing a `RecordId[Machine]` where a `RecordId[Rider]` is expected does not
  compile. Call `.untyped` only when you deliberately need `RecordId[Any]`.
* `RecordRange[A]` represents a SurrealDB record-ID range (CBOR Tag 8 + Tag 49) for multi-row `select(range)` and
  `delete(range)`, separate from single-record `RecordId[A]`.

## CRUD operations

Every CRUD method lives on `SurrealOps[F, S]` (`SurrealClient`, `SurrealSession` and `SurrealTransaction`):

| Call | Returns | Behaviour |
| --- | --- | --- |
| `ops.create(table, value)` | `F[Record[A]]` | creates a record with a server-generated ID |
| `ops.create(id, value)` | `F[Record[A]]` | creates a record at an explicit `RecordId[A]`; fails with `SurrealError.AlreadyExists` if taken |
| `ops.insert(table, values)` | `F[Vector[Record[A]]]` | bulk-inserts a sequence of values into `table` |
| `ops.select(id)` | `F[Option[Record[A]]]` | loads a single record by ID (`None` if absent) |
| `ops.select(range)` | `Read[F, S, Record[A]]` | reads all records matching a `RecordRange[A]` |
| `ops.select(table)` | `TableRead[F, S, A]` | builds a filtered, sorted, paginated table query |
| `ops.select(tableQuery)` | `TableRead[F, S, A]` | starts a `TableRead` from a pre-filtered `TableQuery[A]` |
| `ops.update(id, value)` | `F[Option[Record[A]]]` | replaces the content of an existing record (`None` if absent) |
| `ops.patch(id, update)` | `F[Option[Record[A]]]` | applies typed `Update[A]` clauses (`SET` / `+=`) to an existing record |
| `ops.upsert(id, value)` | `F[Record[A]]` | creates or replaces the record at `id` |
| `ops.delete(id)` | `F[Option[Record[A]]]` | deletes a record by ID and returns the deleted record if it existed |
| `ops.delete(range)` | `F[Vector[Record[A]]]` | deletes all records in `range` and returns the deleted records |
| `ops.deleteAll(table)` | `F[Unit]` | deletes all records in `table` |

## Fields

`Field[E, A]` is an opaque wrapper over a typed `FieldRef`. Build one from a table, from an edge, or directly with
`Field.of`:

```scala
val name1: Field[Rider, String] = riders.field(_.name)
val name2: Field[Rider, String] = Field.of[Rider](_.name)
val name3: Field[Rider, String] = Field.of[Rider, String](_.name)
val raw: Field[Rider, String]   = Field.stored[Rider, String]("legacy_name")
```

* Nested case-class paths work directly (`Field.of[Order](_.shipping.city)`).
* `Field.of` fails at compile time if the selector does not start from its own parameter or does not name case-class
  fields.
* `Field.stored` uses its segments verbatim, bypassing `FieldNaming`, while still backtick-escaping every segment.

## Predicates and `.where(...)`

There are two equivalent ways to write typed predicates:

**1. Inline `.where(...)` macro** (on `Table`, `TableQuery`, `TableRead`, `Edge` and `EdgeStep`):

```scala
val query = riders.where(r => r.country === "AU" && r.name < "M" && r.name =!= "Unknown")
val list  = client.select(machines).where(m => m.cc >= 250 && m.cc <= 450).all
```

Inside `.where(...)`, `PredicateScope` provides `===`, `=!=`, `equalTo`, `notEqualTo`, `in(values)`, `isNone` and
`isNull`, alongside Scala's `<`, `<=`, `>`, `>=` (including `String` comparisons), bare `Boolean` fields (`_.verified`,
`!_.verified`), `&&`, `||` and `!`. Use `equalTo` / `notEqualTo` inside ScalaTest `Matchers` suites where ScalaTest's
`===` shadows `PredicateScope.===`. The macro verifies every field path and parameter type at compile time and emits a
parameterized `Predicate[A]`.

**2. Composable `Predicate[A]` values** (from `Field[A, B]` or `Predicate.of[A]`):

```scala
val isAu: Predicate[Rider]     = riders.field(_.country) === "AU"
val inPool: Predicate[Rider]   = riders.field(_.country).in(Seq("AU", "NZ"))
val notAu: Predicate[Rider]    = !isAu
val combined: Predicate[Rider] = isAu || inPool

client.select(riders).filter(combined).all
```

Every `Field[E, A]` with a `SurrealEncoder[A]` provides both symbolic operators (`===`, `=!=`, `<`, `<=`, `>`, `>=`)
and named equivalents (`equalTo`, `notEqualTo`, `lt`, `lte`, `gt`, `gte`, `in`), plus `isNone` and `isNull`.

Because overloading `.where` breaks Scala 3 placeholder lambdas (`_.cc >= 450`), inline lambdas use `.where(...)` and
pre-built `Predicate[A]` values use `.filter(...)`.

## Table reads, sorting and pagination

`TableRead[F, S, A]` extends `Read[F, S, Record[A]]` and chains immutably:

```scala
val cc = machines.field(_.cc)
val m  = machines.field(_.model)

client
  .select(machines)
  .where(_.cc >= 250)
  .orderBy(cc.desc, m.asc)
  .limit(20)
  .start(40)
  .withOptions(QueryOptions(timeout = Some(5.seconds)))
  .withNaming(FieldNaming.snakeCase)
  .all
```

* Calling `.where(...)` or `.filter(...)` multiple times combines predicates with `AND`.
* `orderBy` accepts one or more `Sort[A]` values built via `field.asc` or `field.desc`.
* `limit` and `start` reject negative values on construction with `IllegalArgumentException`.
* For large tables, call `.pagedStream(pageSize = 1000)` to stream rows lazily in `id ASC` order with true consumer
  backpressure (cannot be combined with custom `orderBy` or `start`).
* Other terminal operations are `.all`, `.one`, `.option`, `.first`, `.value`, `.stream` and `.provisionalStream` — see
  [Streaming and live queries](streaming-and-live.md).

## Partial updates (`Update`)

Build `Update[A]` values from `Field[A, B]` extensions and combine them with `++`, `.and` or `Update.combine`:

| Operation | Field requirement | SurrealQL clause |
| --- | --- | --- |
| `field.set(value)` | `SurrealEncoder[B]` | `field = $p` |
| `field.setNull` | `Field[A, Option[B]]` or `Field[A, Nullable[B]]` | `field = NULL` |
| `field.unset` | any field | `field = NONE` |
| `field.inc(amount)` | `Numeric[B]` + `SurrealEncoder[B]` | `field += $p` (use negative values to decrement) |
| `field.append(value)` | `Vector[B]`, `List[B]` or `Set[B]` + `SurrealEncoder[B]` | `field += $p` |

```scala
val patch = Update.combine(
  machines.field(_.cc).inc(5),
  machines.field(_.tags).append("race"),
)

client.patch(machines.id("crf450"), patch)
```

`Update.empty[A]` is the identity update; passing an empty update to `client.patch` selects the current record without
sending a write.

## Missing tables

SurrealDB 4.0 returns a structured `NotFound` error when selecting from or calling `deleteAll` on a table that has
never been defined or written to. `surreal4s` surfaces that honestly as `SurrealError.NotFound` rather than swallowing
it. Define the table with `DEFINE TABLE ...` during schema setup if you expect reads or `deleteAll` before the first
write.
