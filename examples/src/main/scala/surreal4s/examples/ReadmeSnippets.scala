package surreal4s.examples

import java.util.UUID
import javax.net.ssl.SSLContext
import java.time.Duration as JDuration

import scala.concurrent.duration.*

import cats.effect.IO
import kyo.Scope as KyoScope
import zio.{Task as ZTask, ZIO}

import surreal4s.*
import surreal4s.sql.*
import surreal4s.runtime.cats.{CatsStream, SurrealClientResource as CatsClientResource}
import surreal4s.codec.{CborCodec, DecodingError, FieldNaming, SurrealCodec, SurrealDecoder}
import surreal4s.testkit.{FaultProxy, RecordingObserver, ScriptedLiveFrame, ScriptedStreamFrame, ScriptedTransport}

import surreal4s.runtime.cats.CatsInstances.given

object ReadmeSnippets:
  private type S[A] = CatsStream[IO][A]

  final case class Rider(name: String, country: String) derives SurrealCodec
  final case class Machine(model: String, cc: Int, tags: Vector[String] = Vector.empty) derives SurrealCodec
  final case class Brand(name: String, country: String) derives SurrealCodec
  final case class Rode(season: Int) derives SurrealCodec
  final case class CountryCount(country: String, total: Long) derives SurrealDecoder
  final case class Specs(cc: Int, stroke: U8) derives SurrealCodec
  final case class DetailedMachine(model: String, specs: Specs, tags: Set[String]) derives SurrealCodec

  enum RaceClass derives SurrealCodec:
    case Mx250
    case Mx450

  sealed trait RaceEvent derives SurrealCodec
  object RaceEvent:
    case object Flag                                   extends RaceEvent
    final case class Lap(number: Int, seconds: Double) extends RaceEvent

  opaque type CountryCode = String

  object CountryCode:
    def from(raw: String): Either[String, CountryCode] =
      if raw.length == 2 && raw.forall(_.isUpper)
      then Right(raw)
      else Left(s"Expected 2-letter uppercase ISO country code, got '$raw'")

    extension (code: CountryCode) def value: String = code

    given SurrealCodec[CountryCode] =
      SurrealCodec[String].iemap(from)(_.value)

  val riders   = Table[Rider]("rider")
  val machines = Table[Machine]("machine")
  val brands   = Table[Brand]("brand")
  val rode     = Edge[Rider, Rode, Machine]("rode")
  val madeBy   = Edge.label[Machine, Brand]("made_by")
  val rivals   = Edge.label[Rider, Rider]("rival_of")

  def quickStart: IO[Unit] =
    val settings = ClientSettings
      .of("ws://localhost:8000/ns/main/db/main/rpc")
      .withRootAuth("root", "root")

    CatsClientResource[IO](settings).use { client =>
      for
        jett  <- client.create(riders.id("jett"), Rider("Jett Lawrence", "AU"))
        crf   <- client.create(machines.id("crf450"), Machine("CRF450R", 450))
        honda <- client.create(brands.id("honda"), Brand("Honda", "JP"))
        _     <- client.relate(jett.id, rode, crf.id, Rode(season = 2026))
        _     <- client.relate(crf.id, madeBy, honda.id)
        makes <- client.select(jett.id -> rode.where(_.season === 2026) -> machines -> madeBy -> brands).all
        back  <- client.select((honda.id -> madeBy.reverse -> machines -> rode.reverse -> riders).distinct).all
        _     <- IO.println((makes, back))
      yield ()
    }

  def graphTour(client: SurrealClient[IO, S]): IO[Unit] =
    val jett      = riders.id("jett")
    val hunter    = riders.id("hunter")
    val honda     = brands.id("honda")
    val edgeTable = Identifier.of(madeBy.name)

    val filtered =
      riders.where(_.country === "AU")                        ->
        rode.where(r => r.season >= 2025 && r.season <= 2026) ->
        machines.where(_.cc >= 450)                           ->
        madeBy                                                ->
        brands

    for
      _ <- client.select(jett -> rode -> machines).all
      _ <- client.select((jett -> rode -> machines).distinct).all
      _ <- client.select(jett -> rode.where(_.season === 2026) -> machines -> madeBy -> brands).all
      _ <- client.select(jett -> rode).all
      _ <- client.select(honda -> madeBy.reverse).all
      _ <- client.select((honda -> madeBy.reverse -> machines -> rode.reverse -> riders).distinct).all
      _ <- client.select((machines.id("crf450") -> rode.where(_.season === 2026).reverse -> riders).distinct).all
      _ <- client.select((riders.ids(jett, hunter) -> rode -> machines).distinct.orderBy(machines.field(_.cc).desc).limit(10)).all
      _ <- client.select((jett -> rode -> machines -> rode.reverse -> riders).distinct).all
      _ <- client.select(jett -> rivals.both -> riders).all
      _ <- client.select(riders -> rode -> machines).all
      _ <- client.select(filtered).all
      _ <- client.execute(sql"DEFINE INDEX unique_made_by ON TABLE $edgeTable FIELDS in, out UNIQUE")
      _ <- client.unrelate(jett, rode, machines.id("crf450"))
    yield ()

  def tablesAndUpdates(client: SurrealClient[IO, S]): IO[Unit] =
    val name     = riders.field(_.name)
    val cc       = machines.field(_.cc)
    val tags     = machines.field(_.tags)
    val isAu     = riders.field(_.country) === "AU"
    val inPool   = riders.field(_.country).in(Seq("AU", "NZ"))
    val notAu    = !isAu
    val combined = isAu || inPool || notAu
    val patch    = Update.combine(cc.inc(5), tags.append("race"))
    val byUuid   = riders.id(UUID.randomUUID())
    val byKey    = riders.id(RecordKey.Arr(Vector(SurrealValue.Str("au"), SurrealValue.Int64(1L))))
    val range    = riders.range(Bound.Included(RecordKey.Str("a")), Bound.Excluded(RecordKey.Str("m")))

    val _ = (
      Field.of[Rider](_.name),
      Field.of[Rider, String](_.name),
      Field.stored[Rider, String]("legacy_name"),
      Update.empty[Machine],
      byUuid,
      byKey,
    )

    for
      _ <- client.select(riders).where(_.country === "AU").orderBy(name.asc).limit(10).start(0).all
      _ <- client.select(machines).where(m => m.cc >= 250 && m.cc <= 450).all
      _ <- client.select(riders).filter(combined).withOptions(QueryOptions(timeout = Some(5.seconds))).withNaming(FieldNaming.snakeCase).all
      _ <- client.select(range).all
      _ <- client.delete(range)
      _ <- client.patch(machines.id("crf450"), cc.inc(1) ++ tags.append("factory"))
      _ <- client.patch(machines.id("crf450"), patch)
      _ <- client.delete(riders.id("jett"))
    yield ()

  def sqlTour(client: SurrealClient[IO, S]): IO[Unit] =
    val country = "AU"
    val base    = sql"SELECT * FROM $riders"
    val pred    = Predicate.of[Rider](_.country === "AU")
    val filter  = sql" WHERE $pred"
    val joined  = Sql.join(Vector(base, filter), Sql.empty)
    val ddl     = Sql.unsafeRaw("DEFINE NAMESPACE IF NOT EXISTS app;")

    for
      _ <- client.query[CountryCount](sql"SELECT country, count() AS total FROM $riders WHERE country = $country GROUP BY country").stream.compile.toVector
      _ <- client.query[Vector[Int]](sql"RETURN [1, 2, 3]").value
      _ <- client.query[Record[Rider]](joined).all
      _ <- client.queryRaw(base)
      _ <- client.execute(ddl)
      _ <- client.run[Long]("string::len", SurrealValue.Str("surreal4s"))
      _ <- client.run[Double]("ml::score", "1.0.0", SurrealValue.Int64(42L))
    yield ()

  def transactionsAndSessions(client: SurrealClient[IO, S]): IO[Unit] =
    val options = TransactionOptions.default
      .withIsolation(Isolation.Serializable)
      .withRetryPolicy(RetryPolicy(maxRetries = 3, initialDelay = 25.millis))

    val readOnly = TransactionOptions.default
      .withIsolation(Isolation.Snapshot)
      .withReadOnly(ReadOnlyOptions(maxStaleness = Some(5.seconds), strict = false))

    def addStint(ops: SurrealOps[IO, S], r: RecordId[Rider], m: RecordId[Machine]): IO[Unit] =
      ops.relate(r, rode, m, Rode(2026)).void

    for
      _ <- client.transaction(options) { tx =>
             for
               r <- tx.create(riders.id("hunter"), Rider("Hunter Lawrence", "AU"))
               _ <- addStint(tx, r.id, machines.id("crf450"))
               _ <- tx.query[Long](sql"RETURN string::len(${"surreal4s"})").one
             yield r
           }
      _ <- client.transaction(readOnly)(tx => tx.select(riders).all)
      _ <- client.withSession() { session =>
             for
               _   <- session.signin(Auth.Root("root", "root"))
               _   <- session.use(Some("app"), Some("staging"))
               _   <- session.set("actor", "alice")
               _   <- session.query[String](sql"RETURN $$actor").one
               _   <- session.unset("actor")
               res <- session.select(riders).all
             yield res
           }
    yield ()

  def streamingAndLive(client: SurrealClient[IO, S]): IO[Unit] =
    val _ = (
      client.select(machines).stream,
      client.select(machines).pagedStream(pageSize = 1000),
      client.select(machines).provisionalStream,
      client.live(machines).withBufferCapacity(512).stream,
      client.live(machines.where(_.cc >= 450)).diffStream,
      client.liveQuery[Machine](sql"LIVE SELECT * FROM $machines WHERE cc >= ${450}").stream,
    )
    client.select(machines).where(_.model === "CRF450R").option.void

  def connectingAndErrors(sslContext: SSLContext, client: SurrealClient[IO, S]): IO[Unit] =
    val settings = ClientSettings
      .of("wss://db.example.com/ns/app/db/main/rpc")
      .withRootAuth("root", "root")
      .withConnectTimeout(10.seconds)
      .withRequestTimeout(30.seconds)
      .withPingInterval(30.seconds)
      .withMaxMessageBytes(16 * 1024 * 1024)
      .withReconnect(ReconnectPolicy.default)
      .withSslContext(sslContext)
      .withHeader("X-App", "surreal4s")
      .withFieldNaming(FieldNaming.snakeCase)

    val observer = new Observer[IO]:
      def onEvent(event: ObserverEvent): IO[Unit] =
        event match
          case ObserverEvent.Connected(gen, ver)                          =>
            IO.println(s"connected gen=$gen version=$ver")
          case ObserverEvent.RequestSucceeded(method, duration, _, _)     =>
            IO.println(s"$method succeeded in ${duration.toMillis}ms")
          case ObserverEvent.RequestFailed(method, duration, error, _, _) =>
            IO.println(s"$method failed after ${duration.toMillis}ms: ${error.getMessage}")
          case _                                                          =>
            IO.unit

    val authResource = CatsClientResource.withAuthProvider[IO](settings, IO.pure(Auth.Root("root", "root")), observer = Some(observer))
    val _            = (authResource, settings.withoutReconnect)

    client
      .create(riders.id("jett"), Rider("Jett", "AU"))
      .recoverWith {
        case _: SurrealError.AlreadyExists       => client.upsert(riders.id("jett"), Rider("Jett", "AU"))
        case _: SurrealError.TransactionConflict => client.upsert(riders.id("jett"), Rider("Jett", "AU"))
        case _: SurrealError.NotSent             => client.upsert(riders.id("jett"), Rider("Jett", "AU"))
        case _: SurrealError.RequestTimedOut     => client.upsert(riders.id("jett"), Rider("Jett", "AU"))
      }
      .void

  def codecsAndTestkit: Either[DecodingError, Rider] =
    val bytes: Array[Byte]                       = CborCodec.encode(Rider("Jett", "AU"), FieldNaming.snakeCase)
    val decoded: Either[DecodingError, Rider]    = CborCodec.decode[Rider](bytes, FieldNaming.snakeCase)
    val ast: Either[DecodingError, SurrealValue] = CborCodec.decodeValue(bytes)
    val naming                                   = FieldNaming.snakeCase.withOverride("userId", "user_id")
    val durBytes                                 = (CborCodec.encode(5.seconds), CborCodec.encode(JDuration.ofSeconds(5)))
    val adtBytes                                 = (CborCodec.encode(RaceClass.Mx450), CborCodec.encode[RaceEvent](RaceEvent.Lap(1, 90.5)))

    val transport = new ScriptedTransport()
    val observer  = new RecordingObserver[IO]()
    val client    = transport.client[IO, S](observer = Some(observer))
    val jettObj   = SurrealValue.obj(
      "id"      -> SurrealValue.RecordIdVal("rider", RecordKey.Str("jett")),
      "name"    -> SurrealValue.Str("Jett"),
      "country" -> SurrealValue.Str("AU"),
    )
    transport.onMethod("query")(_ => Right(ScriptedTransport.okQueryResult(SurrealValue.arr(jettObj))))
    transport.onQueryStream { (_, _, sink) =>
      sink.offer(ScriptedStreamFrame.Begin(1, 1)): Unit
      sink.offer(ScriptedStreamFrame.Rows(0, SurrealValue.arr(jettObj))): Unit
      sink.offer(ScriptedStreamFrame.Finished(0, "1ms", None, single = false, error = None)): Unit
      sink.offer(ScriptedStreamFrame.End(1, "1ms", error = None)): Unit
      sink.complete()
    }
    val liveId    = UUID.randomUUID()
    transport.pushLiveFrame(liveId, ScriptedLiveFrame.Notification(liveId, "CREATE", Some(jettObj)))
    val _         = (ast, naming, durBytes, adtBytes, client, observer.events, (h: String, p: Int) => new FaultProxy(h, p))
    decoded

  def otherRuntimes(settings: ClientSettings): Unit =
    val zioProg: ZTask[Vector[Record[Machine]]] =
      import surreal4s.runtime.zio.SurrealClientResource
      import surreal4s.runtime.zio.ZioInstances.given
      ZIO.scoped {
        for
          client <- SurrealClientResource(settings)
          bikes  <- client.select(machines).stream.runCollect.map(_.toVector)
        yield bikes
      }

    val kyoProg =
      import surreal4s.runtime.kyo.SurrealClientResource
      import surreal4s.runtime.kyo.KyoInstances.given
      KyoScope.run {
        for
          client <- SurrealClientResource(settings)
          bikes  <- client.select(machines).stream.run.map(_.toVector)
        yield bikes
      }

    val rapidProg =
      import surreal4s.runtime.rapid.SurrealClientResource
      import surreal4s.runtime.rapid.RapidInstances.given
      SurrealClientResource(settings)(client => client.select(machines).stream.toVector)

    def oxProg =
      import surreal4s.runtime.ox.SurrealClientResource
      import surreal4s.runtime.ox.OxInstances.given
      ox.supervised {
        val client = SurrealClientResource(settings)
        client.select(machines).stream.runToList()
      }

    val _ = (zioProg, kyoProg, rapidProg, () => oxProg)
