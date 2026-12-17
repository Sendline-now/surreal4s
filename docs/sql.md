# Parameterized SurrealQL

[← back to the README](../README.md) · [all guides](README.md)

Use `sql"..."` whenever you need aggregations, `GROUP BY`, `LET` bindings, DDL, custom projections or SurrealQL
features outside the graph and table DSL.

```scala
import surreal4s.*
import surreal4s.sql.*
import surreal4s.codec.SurrealDecoder

final case class CountryCount(country: String, total: Long) derives SurrealDecoder

val country = "AU"
val counts: IO[Vector[CountryCount]] =
  client
    .query[CountryCount](sql"SELECT country, count() AS total FROM $riders WHERE country = $country GROUP BY country")
    .all
```

* [How `sql"..."` binds each argument](#how-sql-binds-each-argument)
* [Composing `Sql` fragments](#composing-sql-fragments)
* [Identifiers and `SqlGuard`](#identifiers-and-sqlguard)
* [Raw SQL escape hatch (`Sql.unsafeRaw`)](#raw-sql-escape-hatch-sqlunsaferaw)
* [`query`, `execute` and `queryRaw`](#query-execute-and-queryraw)
* [Calling SurrealDB functions (`client.run`)](#calling-surrealdb-functions-clientrun)

## How `sql"..."` binds each argument

The `sql` interpolator is a Scala 3 macro that inspects the static type of every interpolated expression at compile
time:

| Argument type | How it is rendered |
| --- | --- |
| `Table[A]` | CBOR Tag 7 `Table` parameter (`$s4s_N`) |
| `RecordId[A]` | CBOR Tag 8 `RecordId` parameter (`$s4s_N`) |
| `RecordRange[A]` | CBOR Tag 8 + Tag 49 `RecordRange` parameter (`$s4s_N`) |
| `Field[E, A]` | escaped field path rendered through `FieldNaming` (e.g. `` `home_country` ``) |
| `Predicate[E]` | flattened SurrealQL boolean expression with every leaf value bound as a CBOR parameter |
| `Identifier` | validated, backtick-escaped identifier (for DDL such as `DEFINE TABLE` / `DEFINE INDEX`) |
| `Sql` | nested fragment spliced in place (propagating its `unsafe` flag) |
| any `A` with `SurrealEncoder[A]` | CBOR parameter (`$s4s_N`) — including `String`, which is **always** a parameter, never raw SQL |

Interpolating a type without a `SurrealEncoder` or calling `sql` on a non-literal `StringContext` fails at compile
time.

Because `String` always binds as a parameter, payloads such as `"AU'; REMOVE TABLE rider; --"` are transmitted as CBOR
text values and cannot alter the parsed SurrealQL statement.

### Literal `$` inside `sql"..."`

To write a SurrealQL session or system variable (such as `$auth`, `$session`, `$name` in `DEFINE ACCESS`, or a variable
bound with `session.set`), escape the dollar sign as `$$` per standard Scala string interpolation:

```scala
session.query[String](sql"RETURN $$greeting").one
```

## Composing `Sql` fragments

`Sql` values compose with `++` and `Sql.join`, and `Sql.empty` is the empty fragment:

```scala
val base    = sql"SELECT * FROM $riders"
val pred    = Predicate.of[Rider](_.country === "AU")
val filter  = sql" WHERE $pred"
val clauses = Sql.join(Vector(base, filter), Sql.empty)
```

Up to 4,096 parameters may be bound in a single query; exceeding that throws `IllegalArgumentException` before sending.

## Identifiers and `SqlGuard`

* `Identifier.of(name)` validates that `name` is non-empty, valid UTF-8 and contains no control characters, and
  backtick-escapes `` ` `` and `\` when rendered.
* `Identifier.validateVariableName(name)` also rejects SurrealDB's protected variable names (`Identifier.ProtectedVarNames`:
  `access`, `auth`, `token`, `session`), used by `session.set` and `session.unset`.
* **`SqlGuard`** scans every rendered non-unsafe query before transmission and rejects any interpolated parameter
  placeholder that lands inside a string literal (`'...'`, `"..."`), backtick/angle identifier, or comment
  (`#`, `--`, `//`, `/* ... */`). That catches subtle mistakes such as `sql"SELECT '$param'"` (which would treat
  `$s4s_0` as a literal string instead of a parameter) with `IllegalArgumentException`.

## Raw SQL escape hatch (`Sql.unsafeRaw`)

When dynamic DDL or runtime-constructed SQL cannot be expressed with `Identifier.of` and `sql"..."`, opt in explicitly
with `Sql.unsafeRaw`:

```scala
val ddl: Sql = Sql.unsafeRaw("DEFINE NAMESPACE IF NOT EXISTS app;")
```

* `unsafeRaw` bypasses `SqlGuard` for that fragment.
* Composing an unsafe fragment via `++` or `$frag` inside `sql"..."` propagates `sql.unsafe == true` to the outer query.
* Every request carrying an unsafe fragment emits `ObserverEvent.RequestSent(..., unsafeSql = true)` so security audits
  and metrics can alert on raw SQL usage.

## `query`, `execute` and `queryRaw`

| Call | Returns | Use it for |
| --- | --- | --- |
| `client.query[A](sql)` | `Read[F, S, A]` | typed reads (`.all`, `.one`, `.option`, `.first`, `.value`, `.stream`, `.provisionalStream`); decodes the last statement's result |
| `client.execute(sql)` | `F[Unit]` | DDL, `LET`/`CREATE`/`UPDATE`/`DELETE` scripts where you only care that every statement succeeded |
| `client.queryRaw(sql)` | `F[Vector[StatementResult]]` | multi-statement scripts where you want every statement's `index`, `time`, `statementType` and `Either[SurrealError.ServerError, SurrealValue]` |

On `query` and `execute`, if a multi-statement script fails, `surreal4s` scans every statement result and selects the
primary root cause — skipping secondary `QueryNotExecuted` and `QueryCancelled` entries from statements aborted by an
earlier failure — wrapping multiple failures in `SurrealError.StatementFailed(rootCause, failures)`.

## Calling SurrealDB functions (`client.run`)

Invoke built-in or `fn::` custom functions over the `run` RPC:

```scala
val len: IO[Long]   = client.run[Long]("string::len", SurrealValue.Str("surreal4s"))
val ml: IO[Double]  = client.run[Double]("ml::score", "1.0.0", SurrealValue.Int64(42L))
```

**`run` is not exposed on `SurrealTransaction`**, because SurrealDB ignores the `txn` field on the `run` RPC. Inside
a transaction, invoke the function through `tx.query`:

```scala
client.transaction() { tx =>
  tx.query[Long](sql"RETURN string::len(${"surreal4s"})").one
}
```
