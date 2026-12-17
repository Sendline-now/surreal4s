# Graph traversals

[← back to the README](../README.md) · [all guides](README.md)

SurrealDB represents relations as first-class edge tables connecting vertices through `in` and `out`. `surreal4s`
models vertices as `Table[A]` and edges as `Edge[From, Data, To]`, and checks every hop of a traversal at compile time.

```scala
import surreal4s.*
import surreal4s.codec.SurrealCodec

final case class Rider(name: String, country: String) derives SurrealCodec
final case class Machine(model: String, cc: Int) derives SurrealCodec
final case class Brand(name: String, country: String) derives SurrealCodec
final case class Rode(season: Int) derives SurrealCodec

val riders   = Table[Rider]("rider")
val machines = Table[Machine]("machine")
val brands   = Table[Brand]("brand")

val rode   = Edge[Rider, Rode, Machine]("rode")
val madeBy = Edge.label[Machine, Brand]("made_by")

val path = riders.id("jett") -> rode.where(_.season === 2026) -> machines -> madeBy -> brands
// GraphPath[Brand]
```

* [Tables, records and edges](#tables-records-and-edges)
* [Creating and deleting relations (`relate` / `unrelate`)](#creating-and-deleting-relations-relate--unrelate)
* [Traversing with `->`](#traversing-with--)
* [Reverse and bidirectional traversals](#reverse-and-bidirectional-traversals)
* [Filtering nodes and edges](#filtering-nodes-and-edges)
* [Stopping on an edge (`EdgeRecord`)](#stopping-on-an-edge-edgerecord)
* [Duplicates, ordering and limits](#duplicates-ordering-and-limits)
* [What the compiler checks and what is runtime-checked](#what-the-compiler-checks-and-what-is-runtime-checked)
* [Unique edges and advanced SurrealQL graph queries](#unique-edges-and-advanced-surrealql-graph-queries)

## Tables, records and edges

Domain case classes do not carry database IDs:

* **`RecordId[A]`** identifies a record in table `A` (`riders.id("jett")`, `riders.id(42L)`, `riders.id(uuid)`, or
  `RecordId[Rider]("rider", "jett")`). Building an ID via `table.id(...)` attaches the table's `FieldNaming` without
  affecting `equals` or `hashCode`.
* **`Record[A](id: RecordId[A], value: A)`** is what vertex reads and writes decode to.
* **`Edge[From, Data, To](name)`** describes a directed relation from `From` to `To` carrying payload `Data`.
* **`Edge.label[From, To]("made_by")`** creates a payload-less edge of type `Edge[From, Edge.Empty["made_by"], To]`.
  Because the edge name is tracked as a singleton type parameter, a `RecordId[Edge.Empty["made_by"]]` cannot be passed
  where a `RecordId[Edge.Empty["sponsored_by"]]` is expected.
* **`EdgeRecord[From, Data, To](id: RecordId[Data], in: RecordId[From], out: RecordId[To], value: Data)`** is what
  `relate` and edge-stopping traversals return.

Both `Table` and `Edge` validate their identifier on construction (`Identifier.validate`, rejecting empty names and
control characters) and backtick-escape identifiers when rendering SurrealQL. `Table[A]` rejects models that declare a
reserved `id` field, and `Edge[From, Data, To]` rejects data models that declare `id`, `in` or `out`.

## Creating and deleting relations (`relate` / `unrelate`)

```scala
for
  stint <- client.relate(jett.id, rode, crf.id, Rode(season = 2026)) // IO[EdgeRecord[Rider, Rode, Machine]]
  maker <- client.relate(crf.id, madeBy, honda.id)                   // IO[EdgeRecord[Machine, Edge.Empty["made_by"], Brand]]
  _     <- client.unrelate(jett.id, rode, crf.id)                    // IO[Unit]
yield (stint, maker)
```

* `relate` with a payload edge takes `(from, edge, to, data)` and requires `from: RecordId[From]` and `to: RecordId[To]`.
* `relate` with a label edge (`Edge.Empty[Name]`) omits the `data` argument.
* Swapping `from` and `to` or passing a `RecordId` from another table does not compile.

## Traversing with `->`

Every traversal uses one left-associative operator, `->`:

```scala
// Single-record root
client.select(jett.id -> rode -> machines).all                                       // IO[Vector[Record[Machine]]]
client.select(jett.id -> rode -> machines -> madeBy -> brands).all                   // IO[Vector[Record[Brand]]]

// Multi-record root
client.select(riders.ids(jett.id, hunter.id) -> rode -> machines).all                // IO[Vector[Record[Machine]]]

// Table-rooted
client.select(riders -> rode -> machines).all                                        // IO[Vector[Record[Machine]]]
client.select(riders.where(_.country === "AU") -> rode -> machines).all              // IO[Vector[Record[Machine]]]
```

`RecordId`, `RecordIds`, `Table`, `TableQuery`, `GraphPath` and `EdgePath` all own polymorphic `->` members backed by
`RecordArrow`, `NodeArrow` and `EdgeArrow` so invalid hops fail directly at the offending hop (never falling back to
`Predef.ArrowAssoc` `Tuple2`), while `Map("k" -> v)` continues working everywhere with `import surreal4s.*`.

Every `client.select(path)` returns a [`Read[F, S, Record[Target]]`](streaming-and-live.md), giving you `.all`, `.one`,
`.option`, `.first`, `.value`, `.stream` and `.provisionalStream`.

## Reverse and bidirectional traversals

Use `.reverse` on any `Edge` or filtered `EdgeStep` to walk `<-` (incoming), and `.both` to walk `<->` (either
direction):

```scala
// Reverse: Brand <- made_by <- Machine <- rode <- Rider
client.select((honda.id -> madeBy.reverse -> machines -> rode.reverse -> riders).distinct).all

// Reverse after filtering (both orders preserve the predicate)
client.select((crf.id -> rode.where(_.season === 2026).reverse -> riders).distinct).all

// Mixed direction: Rider -> rode -> Machine <- rode <- Rider (teammates who rode the same machine)
client.select((jett.id -> rode -> machines -> rode.reverse -> riders).distinct).all

// Bidirectional (.both requires From =:= To via SymmetricEdge)
val rivals = Edge.label[Rider, Rider]("rival_of")
client.select(jett.id -> rivals.both -> riders).all
```

* Calling `.both` on an asymmetric edge such as `Edge[Rider, Rode, Machine]` fails to compile with:
  `bidirectional traversal (.both) requires an edge with identical source and target types, not Rider and Machine`.
* `.reverse` swaps the traversal's step direction (`StepFrom = To`, `StepTo = From`) while keeping the physical
  `EdgeIn` and `EdgeOut` types intact on `EdgeRecord`.
* **Note on `.both` and the root vertex:** SurrealDB's `<->edge<->table` traversal walks both endpoints of each
  matching edge and therefore includes the starting record itself alongside its neighbors. Call `.distinct` and filter
  out the starting ID (`.filter(_.id != jett.id)`) if you want only neighbors.

## Filtering nodes and edges

Attach predicates directly to any `Table`, `TableQuery` or `EdgeStep` using `.where(...)` (inline macro) or
`.filter(predicate)` (pre-built `Predicate`):

```scala
val filtered =
  riders.where(_.country === "AU") ->
    rode.where(r => r.season >= 2025 && r.season <= 2026) ->
    machines.where(_.cc >= 450) ->
    madeBy ->
    brands
```

Supported inside `.where(...)`:

* `===`, `=!=`, `equalTo`, `notEqualTo`, `<`, `<=`, `>`, `>=` (including `String` comparisons), `in(Seq(...))`, `isNone`,
  `isNull`
* bare `Boolean` fields (`_.verified`, `!_.verified`) and boolean connectives `&&`, `||`, `!`
* nested case-class field selectors (e.g. `_.specs.cc >= 450`)

All values are bound as CBOR query parameters (`$p0`, `$p1`, ...), and field names follow the `Table`/`Edge`'s
`FieldNaming`.

## Stopping on an edge (`EdgeRecord`)

If a traversal ends on an edge instead of a target table, `client.select` decodes the edge records themselves,
including both typed endpoint IDs (`in` and `out`):

```scala
val stints: IO[Vector[EdgeRecord[Rider, Rode, Machine]]] =
  client.select(jett.id -> rode).all

val incoming: IO[Vector[EdgeRecord[Machine, Edge.Empty["made_by"], Brand]]] =
  client.select(honda.id -> madeBy.reverse).all
```

Notice that on `honda.id -> madeBy.reverse`, the decoded `EdgeRecord` still has `in: RecordId[Machine]` and
`out: RecordId[Brand]` matching SurrealDB's physical `in`/`out` fields.

## Duplicates, ordering and limits

SurrealDB returns one row per traversed edge path (if Jett rode the CRF450R in both 2025 and 2026, two `rode` edges
lead to `machine:crf450`):

* Record-rooted, multi-record (`Table.ids`) and table-rooted traversals **preserve duplicates by default**, so edge
  multiplicities are never silently lost.
* Call `.distinct` on any `GraphPath[A]` to deduplicate on the server via `array::distinct(...)`.
* Call `.orderBy(sort, more*)`, `.limit(count)` and `.start(offset)` on the final `GraphPath[A]` to sort and slice the
  traversed result set on the server:

```scala
val topMachines =
  (riders.ids(jett.id, hunter.id) -> rode -> machines)
    .distinct
    .orderBy(machines.field(_.cc).desc)
    .limit(10)

client.select(topMachines).all
```

## What the compiler checks and what is runtime-checked

Every graph shape mistake fails at the exact hop where types disagree (never silently turning into a `Tuple2`):

| Mistake | Compile error |
| --- | --- |
| `riders.id("jett") -> madeBy` | `cannot traverse from RecordId[Rider] via Edge[Machine, ...]` (`EdgeMatches[Rider, Machine]` missing) |
| `riders -> madeBy` | `Cannot traverse from Rider using Edge[Machine, ...]` |
| `riders.id("jett") -> rode -> madeBy` | `Cannot traverse from edge arriving at Machine using Edge[...]. After an edge, -> expects a Table or TableQuery` |
| `(riders.id("jett") -> rode -> machines) -> brands` | `Cannot traverse from Machine using Table[Brand]. After a node, table, or path, -> expects an Edge or EdgeStep` |
| `riders -> machines` / `riders.where(...) -> machines` | `Cannot traverse from Rider using Table[Machine]. After a node, table, or path, -> expects an Edge or EdgeStep` |
| `riders.id("jett") -> rode -> brands` | `After an edge, -> expects a Table or TableQuery for Machine` |
| `machines.id("crf450") -> rode -> riders` | `cannot traverse from RecordId[Machine] via Edge[Rider, ...]` (needs `rode.reverse`) |
| `rode.both` | `bidirectional traversal (.both) requires an edge with identical source and target types` |
| `client.relate(crf.id, rode, jett.id, Rode(2026))` | type mismatch (`RecordId[Machine]` vs `RecordId[Rider]`) |
| `rode.where(_.season === "2026")` | type mismatch (`Int` vs `String`) |

**Model class vs table name:** type parameters on `Table[A]`, `RecordId[A]` and `Edge[From, Data, To]` are keyed by
the Scala model class (`Rider`, `Machine`), not the runtime table name string. If you declare two tables with the same
case class (`Table[Machine]("machine")` and `Table[Machine]("machine_archive")`), or construct a `RecordId[Machine]`
manually with a mismatched table string (`RecordId[Machine]("rider", "jett")`), the compiler treats them as the same
type `Machine`; `SurrealDecoder.recordDecoder` catches table-name mismatches on decode via
`DecodingError.TableMismatch`. Wrap distinct tables in separate model types if you want compile-time separation between
them.

## Unique edges and advanced SurrealQL graph queries

SurrealDB 4.0's `RELATE ... UNIQUE` syntax does not guarantee uniqueness between `(in, out)` pairs on its own. If your
domain requires at most one edge between a given source and target, define a unique index on the edge table:

```scala
import surreal4s.sql.*

val edgeTable = Identifier.of(madeBy.name)
client.execute(sql"DEFINE INDEX unique_made_by ON TABLE $edgeTable FIELDS in, out UNIQUE")
```

For SurrealQL graph features outside the typed `->` builder — such as variable-depth recursive traversals or fetching
edge fields together with a resolved target record — drop smoothly into `sql"..."` with typed `Record[A]` decoders:

```scala
// Recursive traversal up to depth 3
val network: IO[Vector[Record[Rider]]] =
  client.query[Record[Rider]](sql"SELECT * FROM $me.{..3+collect}->friend_of->rider").all

// Edge payload joined with its resolved vertex via FETCH
final case class PartFit(reason: String, part: Record[Part]) derives SurrealDecoder
val fits: IO[Vector[PartFit]] =
  client.query[PartFit](sql"SELECT reason, in AS part FROM $crf<-fits FETCH part").all
```
