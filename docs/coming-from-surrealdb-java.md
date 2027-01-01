# Coming from the official Java SDK

[← back to the README](../README.md) · [all guides](README.md)

The database stays as it is: same server, namespaces, tables, record ids and SurrealQL. What changes is the client. The
SDK is a Java API over the Rust client, and each of its calls blocks the thread until the server answers. `surreal4s`
speaks the binary protocol from the JVM, returns effects, and has no native library to load.

One thing needs care before the first write: dates. The SDK stores a `LocalDate`, a `LocalTime` and a `LocalDateTime`
in kinds that `surreal4s` does not read with its own codecs for these types. [What is already stored](#what-is-already-stored)
has the codecs that do.

Both clients can live in one service while you move it one query at a time. They open separate connections and share
nothing but the server:

```scala together
def clients(uri: String) =
  val sdk = Resource
    .fromAutoCloseable(IO.blocking(Surreal()))
    .evalTap { db =>
      IO.blocking {
        db.connect(uri)
        db.signin(RootCredential("root", "root"))
        db.useNs("main").useDb("main")
      }
    }

  val settings = ClientSettings
    .of(s"$uri/ns/main/db/main/rpc")
    .withRootAuth("root", "root")

  (sdk, SurrealClientResource[IO](settings)).tupled
```

This page was checked against `com.surrealdb:surrealdb` 3.0.0 and SurrealDB 4.0. The examples use
cats-effect; [Runtimes](runtimes.md) has the imports for ZIO, Kyo, rapid and ox.

* [Side by side](#side-by-side)
* [Before you start](#before-you-start)
* [The move, step by step](#the-move-step-by-step)
* [What is already stored](#what-is-already-stored)
* [Calls, old and new](#calls-old-and-new)
* [What behaves differently](#what-behaves-differently)
* [Tests](#tests)

## Side by side

The models. The SDK maps Java records and classes with a public constructor without parameters; `surreal4s` derives a
codec for a case class. `uri` below is `ws://localhost:8000` in both programs.

<table>
<tr><th width="50%">Java SDK</th><th width="50%">surreal4s</th></tr>
<tr><td valign="top">

```java
public record Rider(String name, String country) {}

public record Machine(String model, int cc) {}

public record Rode(int season) {}
```

</td><td valign="top">

```scala surreal4s
final case class Rider(name: String, country: String)
    derives SurrealCodec
final case class Machine(model: String, cc: Int)
    derives SurrealCodec
final case class Rode(season: Int) derives SurrealCodec

val riders   = Table[Rider]("rider")
val machines = Table[Machine]("machine")
val rode     = Edge[Rider, Rode, Machine]("rode")
```

</td></tr>
</table>

Connecting and signing in. The address of `surreal4s` names the namespace and the database, and the credentials belong
to the settings, so a reconnect signs in again without your code.

<table>
<tr><th width="50%">Java SDK</th><th width="50%">surreal4s</th></tr>
<tr><td valign="top">

```scala sdk
def connect(uri: String) =
  val db = Surreal()
  db.connect(uri)
  db.signin(RootCredential("root", "root"))
  db.useNs("main").useDb("main")
```

</td><td valign="top">

```scala surreal4s
def connect(uri: String) =
  val settings = ClientSettings
    .of(s"$uri/ns/main/db/main/rpc")
    .withRootAuth("root", "root")
  SurrealClientResource[IO](settings)
```

</td></tr>
</table>

Creating two records, a graph edge between them, and reading one back:

<table>
<tr><th width="50%">Java SDK</th><th width="50%">surreal4s</th></tr>
<tr><td valign="top">

```scala sdk
def save(db: Surreal) =
  val jett = RecordId("rider", "jett")
  val crf  = RecordId("machine", "crf450")

  db.create(classOf[Rider], jett, Rider("Jett", "AU"))
  db.create(classOf[Machine], crf, Machine("CRF450R", 450))
  db.relate(jett, "rode", crf, Rode(2026))
  db.select(classOf[Rider], jett)
```

</td><td valign="top">

```scala surreal4s
def save(client: Client) =
  val jett = riders.id("jett")
  val crf  = machines.id("crf450")

  for
    _     <- client.create(jett, Rider("Jett", "AU"))
    _     <- client.create(crf, Machine("CRF450R", 450))
    _     <- client.relate(jett, rode, crf, Rode(2026))
    found <- client.select(jett)
  yield found
```

</td></tr>
</table>

A query with a parameter, and a walk along the edge. The path on the right is checked by the compiler: an edge that
does not start at a rider does not compile.

<table>
<tr><th width="50%">Java SDK</th><th width="50%">surreal4s</th></tr>
<tr><td valign="top">

```scala sdk
def find(db: Surreal) =
  val found = db.query(
    "SELECT * FROM machine WHERE cc >= $cc ORDER BY cc",
    java.util.Map.of("cc", 450)
  ).take(0).getArray
  found.iterator(classOf[Machine]).asScala.toList

def ridden(db: Surreal) =
  val ridden = db.query(
    "SELECT VALUE ->rode->machine.* FROM ONLY $rider",
    java.util.Map.of("rider", RecordId("rider", "jett"))
  ).take(0).getArray
  ridden.iterator(classOf[Machine]).asScala.toList
```

</td><td valign="top">

```scala surreal4s
def find(client: Client) =
  client
    .select(machines)
    .where(_.cc >= 450)
    .orderBy(machines.field(_.cc).asc)
    .all

def ridden(client: Client) =
  client
    .select(riders.id("jett") -> rode -> machines)
    .all
```

</td></tr>
</table>

Changing one field, and two writes in a transaction. A transaction of the SDK takes SurrealQL only; `tx` on the right
has the same calls as the client.

<table>
<tr><th width="50%">Java SDK</th><th width="50%">surreal4s</th></tr>
<tr><td valign="top">

```scala sdk
def tune(db: Surreal) =
  db.update(
    RecordId("machine", "crf450"),
    UpType.MERGE,
    java.util.Map.of("cc", 449)
  )

def join(db: Surreal) =
  Using.resource(db.beginTransaction()) { tx =>
    tx.query(
      "CREATE rider:hunter CONTENT $rider",
      java.util.Map.of("rider", Rider("Hunter", "AU"))
    ).take(0)
    tx.query("UPDATE machine:crf450 SET cc -= 1").take(0)
    tx.commit()
  }
```

</td><td valign="top">

```scala surreal4s
def tune(client: Client) =
  client.patch(
    machines.id("crf450"),
    machines.field(_.cc).set(449),
  )

def join(client: Client) =
  client.transaction() { tx =>
    for
      _ <- tx.create(
             riders.id("hunter"),
             Rider("Hunter", "AU"),
           )
      _ <- tx.patch(
             machines.id("crf450"),
             machines.field(_.cc).inc(-1),
           )
    yield ()
  }
```

</td></tr>
</table>

Following the changes of a table:

<table>
<tr><th width="50%">Java SDK</th><th width="50%">surreal4s</th></tr>
<tr><td valign="top">

```scala sdk
def watch(db: Surreal) =
  Using.resource(db.selectLive("rider")) { live =>
    Iterator
      .continually(live.next())
      .takeWhile(_.isPresent)
      .foreach(change => println(change.get.getAction))
  }
```

</td><td valign="top">

```scala surreal4s
def watch(client: Client) =
  client
    .live(riders)
    .stream
    .evalMap(change => IO.println(change))
    .compile
    .drain
```

</td></tr>
</table>

## Before you start

Stay with the SDK if one of these is true:

* You run the database inside your process. The SDK has embedded engines, `memory` and `surrealkv://`; `surreal4s` only
  connects to a server.
* The code is Java or Scala 2, or runs on a Java older than 17. The SDK supports Java 8.
* Your server is older than 4.0. SDK 3.0.0 is also tested against servers 3.1 to 3.3; `surreal4s` refuses to connect to
  anything but 4.x.
* You reach the server over HTTP or gRPC. `surreal4s` has WebSocket only, `ws://` and `wss://`.
* You export or import databases from code with `exportSql` and `importSql`. There is no such call here.
* Your service is blocking code on threads you are happy with. There is little to gain from putting effects around it.

You need Scala 3.9 and JDK 17 or newer (21 for `surreal4s-rapid` and `surreal4s-ox`, 25 for `surreal4s-kyo`).

What you can remove at the end is the native part. The jar of SDK 3.0.0 is 574 MB, because it holds a library for each
platform, and at startup the SDK unpacks the one it needs into a temporary directory. `surreal4s` needs neither the
space nor a writable directory.

## The move, step by step

1. **Add `surreal4s` next to the SDK.** They have no classes in common, so there is nothing to exclude.

   ```scala
   libraryDependencies += "now.sendline" %% "surreal4s-cats" % "1.1.0"
   ```

2. **Write the models as case classes.** An `id` field leaves the model: `surreal4s` returns `Record[A]` with `id` and
   `value`, and rejects a model that declares `id`. The same goes for `in` and `out` of a class that extends `Relation`;
   they are fields of `EdgeRecord`. A link in any other field becomes a `RecordId[Rider]`, and `@SurrealName` becomes a
   [field naming](codecs.md#field-naming-fieldnaming).
3. **Compare the field types with [the table below](#what-is-already-stored)** and add codecs where it asks for them.
4. **Move the reads.** Start with one table and compare the answers of both clients. A read that finds a field it cannot
   decode fails with its path, so this step finds the records your models do not describe.
5. **Move the writes**, one table at a time, all writers of a table together. Two clients writing different kinds into
   one field is the state to avoid.
6. **Move queries as they are.** `$name` and its entry in the map become an interpolated value, which is still sent as a
   parameter: `sql"SELECT * FROM machine WHERE cc >= $cc"`. See [Parameterized SurrealQL](sql.md).
7. **Remove the SDK**, and with it `surrealdb.native.path` if you set it, and the thread pool its calls ran on.

## What is already stored

Text, `int`, `long`, `double`, `boolean`, `BigDecimal`, `Instant`, `Duration`, `UUID`, lists, nested objects and record
links have one form in both libraries. `String`, `Int`, `Long`, `Double`, `Boolean`, `BigDecimal`, `Instant`,
`java.time.Duration` or `FiniteDuration`, `UUID`, `Vector`, a case class and `RecordId` read them and write them back the
same way.

These differ. The middle column is what the SDK writes to a server over a connection:

| Field of the SDK's model | Stored as | In `surreal4s` |
| --- | --- | --- |
| `LocalDate` | `datetime`, midnight in UTC | the codec below |
| `LocalTime` | `duration` since midnight | the codec below |
| `LocalDateTime` | `datetime`, read as UTC | the codec below |
| `ZonedDateTime`, `OffsetDateTime`, `java.util.Date` | `datetime` | `Instant`; the zone was never stored |
| `Period` | text such as `P1M2D` | `String`, or a codec over it with `iemap` |
| `short`, `byte`, `float` | `int`, `int`, `float` | `Int`, `Int`, `Double` keep the kind; `Short`, `Byte`, `Float` read it and write `i16`, `i8`, `f32` |
| `java.util.Set` | array | `Vector` keeps the kind; `Set` reads it and writes a set |
| `byte[]` | array of numbers | `Vector[Int]`; `Array[Byte]` reads only `bytes` |
| `Optional.empty()` | `NULL` | `Option` |
| `null` | no field | `Option` |

The reason for the first three rows is the protocol. SurrealDB 4.0 has the kinds `date`, `time` and `timestamp`, and
`surreal4s` writes them. The SDK sends its requests in an older form of CBOR that lacks them, and widens the values. These
codecs read and write what the SDK does:

```scala stored
given date: SurrealCodec[LocalDate] =
  SurrealCodec[Instant].imap(_.atZone(ZoneOffset.UTC).toLocalDate)(_.atStartOfDay(ZoneOffset.UTC).toInstant)

given dateTime: SurrealCodec[LocalDateTime] =
  SurrealCodec[Instant].imap(LocalDateTime.ofInstant(_, ZoneOffset.UTC))(_.toInstant(ZoneOffset.UTC))

given time: SurrealCodec[LocalTime] =
  SurrealCodec[Duration].imap(LocalTime.MIDNIGHT.plus(_))(time => Duration.ofNanos(time.toNanoOfDay))

final case class Dates(day: LocalDate, start: LocalTime, seen: LocalDateTime) derives SurrealCodec
```

`Duration` is `java.time.Duration`. The givens have to be in scope where the model derives its codec.

* **A schema changes the answer.** A field defined as `TYPE date` or `TYPE timestamp` turns the SDK's datetime into its
  own kind on write. Such a field needs no codec from above. Ask the server when you are not sure:
  `SELECT type::of(day) FROM race LIMIT 10`.
* **You can move to the real kinds later.** Once `surreal4s` is the only writer, `UPDATE race SET day = <date> day`
  rewrites the table, and the codec can go in the same release. A duration has no cast to `time`.
* **`Option` reads both `NULL` and a missing field.** It writes nothing for `None`, where the SDK wrote `NULL` for
  `Optional.empty()`. If queries test for `= NULL`, keep the difference with
  [`Nullable`](codecs.md#optiona-vs-nullablea) or test for both.
* **Enums.** The SDK leaves an enum out of the record without an error, so models keep the name as text. A Scala enum
  without fields that `derives SurrealCodec` reads and writes that text. Name the cases as it is stored.
* **Record links** keep their kind. Text, integer and UUID keys become `riders.id("jett")`, `riders.id(42L)` and
  `riders.id(uuid)`; the text `"42"` and the number `42` are two different records in both libraries.

## Calls, old and new

| Java SDK | surreal4s |
| --- | --- |
| `signin(RootCredential(…))` | `settings.withRootAuth(…)` |
| `signin(RecordCredential(…))` | `settings.withRecordAuth(…)` |
| `authenticate(token)` | `settings.withToken(token)` |
| `newSession()` | `client.withSession(clone = true) { session => … }` |
| `create(type, id, value)` | `client.create(id, value)` |
| `create(type, "rider", value)` | `client.create(riders, value)` |
| `insert(type, "rider", values…)` | `client.insert(riders, values)` |
| `select(type, id)` | `client.select(id)` |
| `select(type, "rider")` | `client.select(riders).all` or `.stream` |
| `update(type, id, UpType.CONTENT, value)` | `client.update(id, value)` |
| `update(id, UpType.MERGE, map)` | `client.patch(id, field.set(…) ++ other.inc(1))` |
| `update("rider", …)` for a whole table | `client.execute(sql"UPDATE $riders SET …")` |
| `upsert(type, id, UpType.CONTENT, value)` | `client.upsert(id, value)` |
| `delete(id)` | `client.delete(id)`, which returns the deleted record |
| `delete("rider")` | `client.deleteAll(riders)` |
| `relate(from, "rode", to, value)` | `client.relate(from, rode, to, value)` |
| `query(sql, params).take(0)` | `client.query[A](sql"…").all`, `.one`, `.option` or `.stream` |
| `query(sql)` with several statements | `client.queryRaw(sql"…")` |
| `run(name, args…)` | `client.run[A](name, args…)` |
| `beginTransaction()`, `commit()`, `cancel()` | `client.transaction() { tx => … }` |
| `selectLive("rider")` | `client.live(riders).stream` |

## What behaves differently

* **A failed statement cannot be missed.** `query` of the SDK returns normally when a statement fails, and the error is
  thrown by `take` for that statement. Without `take` it goes unnoticed, in a transaction too. `query` and `execute` here
  check every statement and fail the effect. `queryRaw` returns each result for you to look at.
* **An update of a missing record is `None`.** The SDK throws a `SurrealException`. Neither creates the record;
  `upsert` does.
* **A missing field is an error.** The SDK fills a component of a Java record that is not in the database with `0`,
  `false` or `null`. `surreal4s` fails with the path of the field, unless the type is an `Option` or the field has a
  default value.
* **Cancellation and timeouts.** A call of the SDK occupies its thread until it ends, and it takes no timeout, so under
  an effect runtime it needs `IO.blocking` and cannot be interrupted. A call here releases the thread, fails after 30
  seconds by default, and can be canceled. A write that has already been sent may still happen on the server; see
  [Errors](errors.md#connection-timeout-and-write-outcome-errors).
* **Errors have types in both.** `ServerException` and its subclasses become cases of `SurrealError`. A lost connection
  has two: `NotSent` is safe to repeat, `OutcomeUnknown` is not.
* **Transactions end by themselves.** The block commits when it succeeds and rolls back on an error or cancellation.
  Conflicts can be retried, [if you ask for it](transactions-and-sessions.md#transaction-options-and-opt-in-retries).
* **Live queries have a bounded buffer.** The SDK keeps a thread for each live query and queues notifications without a
  limit. Here a consumer that falls behind gets `SlowConsumer`. After a reconnect the stream goes on with
  `ResumedAfterGap`, which tells you that changes may be missing.
* **A live query can have a condition**, `client.live(machines.where(_.cc >= 450))`, and events carry decoded records.
* **Nothing to close per result.** `Response`, `Value` and `Array` of the SDK hold native memory until they are closed or
  collected. Here only the client is a resource.

## Tests

If your tests run on the SDK's `memory` engine, they need a server now. SurrealDB starts in memory in a container:
`surrealdb/surrealdb:v4.1.6` with the command `start --user root --pass root memory`. For tests without a server there
is `surreal4s-testkit` with `ScriptedTransport`. [Testing](testing.md) shows both.
