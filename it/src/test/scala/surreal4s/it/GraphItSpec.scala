package surreal4s.it

import java.util.UUID
import java.time.{Duration as JDuration, Instant, LocalDate, LocalDateTime, LocalTime}

import scala.concurrent.duration.*

import cats.effect.IO
import cats.effect.testing.scalatest.AsyncIOSpec
import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AsyncWordSpec

import surreal4s.*
import surreal4s.sql.*
import surreal4s.runtime.cats.*
import surreal4s.runtime.cats.CatsInstances.given
import surreal4s.codec.{FieldNaming, SurrealCodec, SurrealDecoder}

final class GraphItSpec extends AsyncWordSpec, AsyncIOSpec, Matchers, BeforeAndAfterAll:
  import GraphItSpec.*

  private var server: SurrealTestServer = scala.compiletime.uninitialized

  override protected def beforeAll(): Unit =
    server = SurrealTestServer.start()

  override protected def afterAll(): Unit =
    if server != null
    then server.close()

  private def freshSettings(): ClientSettings =
    val (ns, db) = server.freshNamespace("graph")
    ClientSettings
      .of(server.wsUrl(ns, db))
      .withRootAuth("root", "root")

  "surreal4s against real SurrealDB 4.0.2" should {
    "write and traverse the full rider -> machine -> brand graph without a single line of raw SurrealQL" in {
      SurrealClientResource[IO](freshSettings()).use { client =>
        for
          ver     <- client.version
          _        = ver.major shouldBe 4
          jett    <- client.create(riders.id("jett"), Rider("Jett Lawrence", "AU"))
          hunter  <- client.create(riders.id("hunter"), Rider("Hunter Lawrence", "AU"))
          eli     <- client.create(riders.id("eli"), Rider("Eli Tomac", "US"))
          crf     <- client.create(machines.id("crf450"), Machine("CRF450R", 450))
          yz      <- client.create(machines.id("yz450"), Machine("YZ450F", 450))
          honda   <- client.create(brands.id("honda"), Brand("Honda", "JP"))
          yamaha  <- client.create(brands.id("yamaha"), Brand("Yamaha", "JP"))
          stint25 <- client.relate(jett.id, rode, crf.id, Rode(season = 2025))
          stint26 <- client.relate(jett.id, rode, crf.id, Rode(season = 2026))
          _       <- client.relate(hunter.id, rode, crf.id, Rode(season = 2026))
          _       <- client.relate(eli.id, rode, yz.id, Rode(season = 2026))
          makerH  <- client.relate(crf.id, madeBy, honda.id)
          _       <- client.relate(yz.id, madeBy, yamaha.id)

          dupMachines  <- client.select(jett.id -> rode -> machines).all
          uniqMachines <- client.select((jett.id -> rode -> machines).distinct).all
          brands2026   <- client.select(jett.id -> rode.where(_.season === 2026) -> machines -> madeBy -> brands).all
          hondaRiders  <- client.select((honda.id -> madeBy.reverse -> machines -> rode.reverse -> riders).distinct).all
          revFiltered  <- client.select((crf.id -> rode.where(_.season === 2026).reverse -> riders).distinct).all
          multiRoot    <- client.select((riders.ids(jett.id, eli.id) -> rode -> machines).distinct.orderBy(machines.field(_.model).asc).limit(2)).all
          jettStints   <- client.select(jett.id -> rode).all
          auMachines   <- client.select(riders.where(_.country === "AU") -> rode -> machines).all
          auUniq       <- client.select((riders.where(_.country === "AU") -> rode -> machines).distinct).all
          auSorted     <- client.select(riders).where(r => r.country === "AU" && r.name < "K").orderBy(riders.field(_.name).asc).all
          patched      <- client.patch(crf.id, machines.field(_.cc).inc(1))
          _            <- client.unrelate(eli.id, rode, yz.id)
          eliAfter     <- client.select(eli.id -> rode -> machines).all
          deleted      <- client.delete(eli.id)
          missing      <- client.select(eli.id)
        yield
          stint25.in shouldBe jett.id
          stint25.out shouldBe crf.id
          stint26.value shouldBe Rode(2026)
          makerH.in shouldBe crf.id
          makerH.out shouldBe honda.id
          dupMachines.size shouldBe 2
          uniqMachines shouldBe Vector(crf)
          brands2026 shouldBe Vector(honda)
          hondaRiders.map(_.value.name).toSet shouldBe Set("Jett Lawrence", "Hunter Lawrence")
          revFiltered.map(_.value.name).toSet shouldBe Set("Jett Lawrence", "Hunter Lawrence")
          multiRoot.map(_.value.model) shouldBe Vector("CRF450R", "YZ450F")
          jettStints.map(_.value.season).toSet shouldBe Set(2025, 2026)
          auMachines.size shouldBe 3
          auUniq shouldBe Vector(crf)
          auSorted.map(_.value.name) shouldBe Vector("Hunter Lawrence", "Jett Lawrence")
          patched.map(_.value.cc) shouldBe Some(451)
          eliAfter shouldBe Vector.empty
          deleted shouldBe Some(eli)
          missing shouldBe None
      }
    }

    "preserve Table FieldNaming.snakeCase across create(id), select(id), update, patch, upsert, delete, and select(table)" in {
      val snakeBikes = Table[SnakeBike]("snake_bike", FieldNaming.snakeCase)
      SurrealClientResource[IO](freshSettings()).use { client =>
        val id1 = snakeBikes.id("b1")
        val id2 = snakeBikes.id("b2")
        for
          c1       <- client.create(snakeBikes, SnakeBike("CRF", 450, isFactory = true))
          c2       <- client.create(id1, SnakeBike("YZ", 450, isFactory = false))
          loaded   <- client.select(id1)
          updated  <- client.update(id1, SnakeBike("YZ", 451, isFactory = true))
          patched  <- client.patch(id1, snakeBikes.field(_.engineCc).inc(9))
          upserted <- client.upsert(id2, SnakeBike("KX", 250, isFactory = false))
          all      <- client.select(snakeBikes).all
          active   <- client.select(snakeBikes).where(_.isFactory).all
          removed  <- client.delete(id2)
        yield
          c1.value shouldBe SnakeBike("CRF", 450, isFactory = true)
          c2.value shouldBe SnakeBike("YZ", 450, isFactory = false)
          loaded shouldBe Some(c2)
          updated.map(_.value.engineCc) shouldBe Some(451)
          patched.map(_.value.engineCc) shouldBe Some(460)
          upserted.value shouldBe SnakeBike("KX", 250, isFactory = false)
          all.size shouldBe 3
          active.map(_.value.bikeModel).toSet shouldBe Set("CRF", "YZ")
          removed shouldBe Some(upserted)
      }
    }

    "prevent repository helpers from escaping client.transaction when taking SurrealOps" in {
      final class RiderRepo(ops: SurrealOps[IO, CatsStream[IO]]):
        def save(id: RecordId[Rider], rider: Rider): IO[Record[Rider]] =
          ops.create(id, rider)

      SurrealClientResource[IO](freshSettings()).use { client =>
        for
          _      <- client.execute(sql"DEFINE TABLE rider SCHEMALESS")
          _      <- client
                      .transaction() { tx =>
                        val repo = new RiderRepo(tx)
                        repo.save(riders.id("rolled_back"), Rider("Ghost", "AU")) *> IO.raiseError[Unit](new RuntimeException("abort"))
                      }
                      .attempt
          loaded <- client.select(riders.id("rolled_back"))
        yield loaded shouldBe None
      }
    }

    "support Read.value, RecordRange, Double widening, BigInt, enums, defaults, and Duration codecs live" in {
      val events  = Table[EventDoc]("event_doc")
      val prices  = Table[PriceDoc]("price_doc")
      val items   = Table[RangeItem]("range_item")
      val bigInts = Table[BigIntDoc]("bigint_doc")
      SurrealClientResource[IO](freshSettings()).use { client =>
        val evDoc   = EventDoc(
          kind = RaceKind.Supercross,
          event = TrackEvent.Lap(5, 91.5),
          timeout = 1500.millis,
          window = JDuration.ofSeconds(45, 250_000_000L),
        )
        val hugePos = BigInt("18446744073709551616")
        val hugeNeg = BigInt("-18446744073709551617")
        for
          vecVal    <- client.query[Vector[Int]](sql"RETURN [1, 2, 3]").value
          noneVal   <- client.query[Option[Int]](sql"RETURN NONE").value
          _         <- client.execute(sql"CREATE price_doc:p1 SET amount = 450")
          _         <- client.execute(sql"CREATE price_doc:p2 SET amount = 12.5dec")
          allPrices <- client.select(prices).all
          sumAmount <- client.query[Double](sql"RETURN math::sum((SELECT VALUE amount FROM $prices))").value
          savedBig  <- client.create(bigInts.id("b1"), BigIntDoc(hugePos, hugeNeg))
          loadedBig <- client.select(bigInts.id("b1"))
          savedEv   <- client.create(events.id("e1"), evDoc)
          _         <- client.execute(sql"CREATE event_doc:e_def SET kind = 'Motocross', event = { _type: 'Flag' }, timeout = 2s, window = 10s")
          defEv     <- client.select(events.id("e_def"))
          _         <- client.create(items.id("a"), RangeItem(1))
          _         <- client.create(items.id("b"), RangeItem(2))
          _         <- client.create(items.id("c"), RangeItem(3))
          _         <- client.create(items.id("d"), RangeItem(4))
          range      = items.range(Bound.Included(RecordKey.Str("b")), Bound.Excluded(RecordKey.Str("d")))
          selected  <- client.select(range).all
          deleted   <- client.delete(range)
          remaining <- client.select(items).all
        yield
          vecVal shouldBe Vector(1, 2, 3)
          noneVal shouldBe None
          allPrices.map(_.value.amount).toSet shouldBe Set(450.0, 12.5)
          sumAmount shouldBe 462.5
          savedBig.value shouldBe BigIntDoc(hugePos, hugeNeg)
          loadedBig shouldBe Some(savedBig)
          savedEv.value shouldBe evDoc
          defEv.map(_.value) shouldBe Some(EventDoc(RaceKind.Motocross, TrackEvent.Flag, 2.seconds, JDuration.ofSeconds(10), Vector.empty))
          selected.map(_.value.n) shouldBe Vector(2, 3)
          deleted.map(_.value.n) shouldBe Vector(2, 3)
          remaining.map(_.value.n).toSet shouldBe Set(1, 4)
      }
    }

    "surface SurrealError.NotFound honestly when selecting from a non-existent table" in {
      val ghostTable = Table[Rider]("non_existent_table_xyz")
      SurrealClientResource[IO](freshSettings()).use { client =>
        client.select(ghostTable).all.attempt.map { res =>
          res.left.toOption.get shouldBe a[SurrealError.NotFound]
        }
      }
    }

    "round-trip all SurrealDB 4.0 cbor.2 types losslessly" in {
      val sample = AllTypes(
        u8 = U8.unsafe(250),
        u16 = U16.unsafe(65000),
        u32 = U32.unsafe(4000000000L),
        u64 = U64.unsafe(BigInt("18446744073709551615")),
        f16 = F16.unsafe(1.5f),
        f32 = 3.25f,
        dec = BigDecimal("12345.6789"),
        bigDec = BigDecimal("79228162514264337593543950336.50"),
        dt = Instant.parse("2026-05-01T14:22:10.123456789Z"),
        plainDate = SurrealDate.Value(LocalDate.of(2026, 5, 1)),
        infDate = SurrealDate.Infinity,
        endOfDay = SurrealTime.EndOfDay,
        localTime = LocalTime.of(9, 30, 15),
        localTs = LocalDateTime.of(2026, 5, 1, 9, 30, 15),
        interval = SurrealInterval(1, 2, 5000L),
        dur = SurrealDuration.unsafe(BigInt(90), 500000000),
        uuid = UUID.fromString("0189e0a5-1c3d-7abc-8def-0123456789ab"),
        regex = SurrealRegex("^crf[0-9]+$"),
        geo = Geometry.Point(153.0251, -27.4698),
        file = FileRef("media", "/lap1.bin"),
        tags = Set("mx", "sx"),
        nullField = Nullable.Null,
        noneField = Nullable.None,
      )
      SurrealClientResource[IO](freshSettings()).use { client =>
        for
          created <- client.create(allTypes.id("t1"), sample)
          loaded  <- client.select(allTypes.id("t1"))
        yield
          created.value shouldBe sample
          loaded shouldBe Some(created)
      }
    }

    "execute parameterized sql interpolator safely and neutralize SQL injection strings" in {
      val injection = "AU'; REMOVE TABLE rider; --"
      SurrealClientResource[IO](freshSettings()).use { client =>
        for
          _    <- client.create(riders.id("jett"), Rider("Jett Lawrence", "AU"))
          _    <- client.create(riders.id("hunter"), Rider("Hunter Lawrence", "AU"))
          evil <- client.query[Rider](sql"SELECT * FROM $riders WHERE country = $injection").all
          rows <- client.query[CountryCount](sql"SELECT country, count() AS total FROM $riders WHERE country = ${"AU"} GROUP BY country").stream.compile.toVector
          len  <- client.run[Long]("string::len", SurrealValue.Str("surreal4s"))
        yield
          evil shouldBe Vector.empty
          rows shouldBe Vector(CountryCount("AU", 2L))
          len shouldBe 9L
      }
    }

    "isolate session state in withSession without mutating the shared root client" in {
      SurrealClientResource[IO](freshSettings()).use { client =>
        for
          _             <- client.create(riders.id("root_rider"), Rider("Root", "AU"))
          (isoNs, isoDb) = server.freshNamespace("iso")
          sessionRes    <- client.withSession() { session =>
                             for
                               _     <- session.signin(Auth.Root("root", "root"))
                               _     <- session.use(Some(isoNs), Some(isoDb))
                               _     <- session.set("greeting", "hello-session")
                               greet <- session.query[String](sql"RETURN $$greeting").one
                               _     <- session.create(riders.id("iso_rider"), Rider("Isolated", "NZ"))
                               all   <- session.select(riders).all
                             yield (greet, all.map(_.value.name))
                           }
          rootAfter     <- client.select(riders).all
        yield
          sessionRes shouldBe ("hello-session", Vector("Isolated"))
          rootAfter.map(_.value.name) shouldBe Vector("Root")
      }
    }
  }

object GraphItSpec:
  final case class Rider(name: String, country: String) derives SurrealCodec
  final case class Machine(model: String, cc: Int) derives SurrealCodec
  final case class Brand(name: String, country: String) derives SurrealCodec
  final case class Rode(season: Int) derives SurrealCodec
  final case class CountryCount(country: String, total: Long) derives SurrealDecoder
  final case class SnakeBike(bikeModel: String, engineCc: Int, isFactory: Boolean) derives SurrealCodec
  final case class PriceDoc(amount: Double) derives SurrealCodec
  final case class RangeItem(n: Int) derives SurrealCodec
  final case class BigIntDoc(pos: BigInt, neg: BigInt) derives SurrealCodec

  enum RaceKind derives SurrealCodec:
    case Motocross
    case Supercross

  sealed trait TrackEvent derives SurrealCodec
  object TrackEvent:
    case object Flag                                   extends TrackEvent
    final case class Lap(number: Int, seconds: Double) extends TrackEvent

  final case class EventDoc(
      kind: RaceKind,
      event: TrackEvent,
      timeout: FiniteDuration,
      window: JDuration,
      tags: Vector[String] = Vector.empty,
  ) derives SurrealCodec

  final case class AllTypes(
      u8: U8,
      u16: U16,
      u32: U32,
      u64: U64,
      f16: F16,
      f32: Float,
      dec: BigDecimal,
      bigDec: BigDecimal,
      dt: Instant,
      plainDate: SurrealDate,
      infDate: SurrealDate,
      endOfDay: SurrealTime,
      localTime: LocalTime,
      localTs: LocalDateTime,
      interval: SurrealInterval,
      dur: SurrealDuration,
      uuid: UUID,
      regex: SurrealRegex,
      geo: Geometry,
      file: FileRef,
      tags: Set[String],
      nullField: Nullable[Int],
      noneField: Nullable[Int],
  ) derives SurrealCodec

  val riders   = Table[Rider]("rider")
  val machines = Table[Machine]("machine")
  val brands   = Table[Brand]("brand")
  val allTypes = Table[AllTypes]("all_types")
  val rode     = Edge[Rider, Rode, Machine]("rode")
  val madeBy   = Edge.label[Machine, Brand]("made_by")
