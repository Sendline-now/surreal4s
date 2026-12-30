package surreal4s.benchmarks

import java.util.{Optional, UUID}
import java.time.{Duration, Instant, LocalDate, LocalDateTime, LocalTime}

import scala.compiletime.uninitialized

import cats.effect.IO
import org.scalatest.BeforeAndAfterAll
import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers
import org.testcontainers.utility.DockerImageName
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import com.surrealdb.{AlreadyExistsException, RecordId as SdkRecordId, Surreal, SurrealException, ThrownException, UpType}

import surreal4s.sql.*
import surreal4s.codec.SurrealCodec
import surreal4s.{Nullable, RecordId, SurrealError, SurrealValue, Table}

import cats.effect.unsafe.implicits.given
import scala.jdk.CollectionConverters.given

object ComingFromSurrealdbJavaItSpec:
  import ComingFromSurrealdbJavaSideBySideSpec.{After, Stored}

  final case class Entry(
      title: String,
      seats: Int,
      views: Long,
      ratio: Double,
      open: Boolean,
      price: BigDecimal,
      at: Instant,
      length: Duration,
      code: UUID,
      tags: Vector[String],
      rode: After.Rode,
      owner: RecordId[After.Rider],
  ) derives SurrealCodec

  final case class PlainDates(day: LocalDate, start: LocalTime, seen: LocalDateTime) derives SurrealCodec
  final case class PlainDay(day: LocalDate) derives SurrealCodec
  final case class Notes(nick: Option[String], note: Option[String]) derives SurrealCodec
  final case class ExactNotes(nick: Nullable[String], note: Nullable[String]) derives SurrealCodec
  final case class Sizes(laps: Short, ratio: Float, tags: Set[String]) derives SurrealCodec
  final case class PlainSizes(laps: Int, ratio: Double, tags: Vector[String]) derives SurrealCodec

  val entries    = Table[Entry]("entry")
  val dates      = Table[Stored.Dates]("dates")
  val plainDates = Table[PlainDates]("dates")
  val typedDays  = Table[PlainDay]("typed_day")
  val notes      = Table[Notes]("notes")
  val exactNotes = Table[ExactNotes]("notes")
  val sizes      = Table[Sizes]("sizes")
  val plainSizes = Table[PlainSizes]("sizes")

  private val at    = Instant.parse("2026-01-02T03:04:05.123456789Z")
  private val code  = UUID.fromString("0198924f-aa8f-4784-a267-387186fd5ca6")
  private val day   = LocalDate.of(2026, 1, 2)
  private val start = LocalTime.of(9, 30)
  private val seen  = LocalDateTime.of(2026, 1, 2, 3, 4, 5)

  private def sdkEntry =
    guide.Entry(
      "Final",
      40,
      5_000_000_000L,
      0.25,
      true,
      java.math.BigDecimal("79.5"),
      at,
      Duration.ofMinutes(35),
      code,
      List("mx", "final").asJava,
      guide.Rode(2026),
      SdkRecordId("rider", "jett"),
    )

  private def entry =
    Entry(
      "Final",
      40,
      5_000_000_000L,
      0.25,
      true,
      BigDecimal("79.5"),
      at,
      Duration.ofMinutes(35),
      code,
      Vector("mx", "final"),
      After.Rode(2026),
      After.riders.id("jett"),
    )

end ComingFromSurrealdbJavaItSpec

final class ComingFromSurrealdbJavaItSpec extends AnyWordSpec, Matchers, BeforeAndAfterAll:
  import ComingFromSurrealdbJavaItSpec.*
  import ComingFromSurrealdbJavaSideBySideSpec.{After, Before, Stored}

  private var container: GenericContainer[?] = uninitialized
  private var db: Surreal                    = uninitialized
  private var client: After.Client           = uninitialized
  private var closeClient: IO[Unit]          = IO.unit

  override protected def beforeAll(): Unit =
    val image         = sys.env.getOrElse("SURREAL4S_TEST_IMAGE", "surrealdb/surrealdb:v4.0.2")
    val started       = new GenericContainer(DockerImageName.parse(image))
    started.withExposedPorts(8000): Unit
    started.withCommand("start", "--user", "root", "--pass", "root", "--bind", "0.0.0.0:8000", "memory"): Unit
    started.waitingFor(Wait.forHttp("/health").forPort(8000).forStatusCode(200)): Unit
    started.start()
    container = started
    val uri           = s"ws://${started.getHost}:${started.getMappedPort(8000)}"
    db = Before.connect(uri)
    val (opened, end) = run(After.connect(uri).allocated)
    client = opened
    closeClient = end
  end beforeAll

  override protected def afterAll(): Unit =
    run(closeClient)
    if db != null
    then db.close()
    if container != null
    then container.stop()

  private def run[A](io: IO[A]): A = io.unsafeRunSync()

  private def sdk(statement: String): Unit = db.query(statement).take(0): Unit

  private def clear(): Unit =
    List("rode", "rider", "machine").foreach(table => sdk(s"REMOVE TABLE IF EXISTS $table"))

  private def kind(statement: Sql): String =
    run(client.query[SurrealValue](statement).value).typeName

  "The two programs" should {

    "leave the same data behind, each read by the other library" in {
      clear()
      Before.save(db) shouldBe Optional.of(guide.Rider("Jett", "AU"))
      run(After.find(client)).map(_.value) shouldBe Vector(After.Machine("CRF450R", 450))
      run(After.ridden(client)).map(_.value) shouldBe Vector(After.Machine("CRF450R", 450))
      Before.tune(db): Unit
      Before.join(db)
      run(client.select(After.machines.id("crf450"))).map(_.value.cc) shouldBe Some(448)
      run(client.select(After.riders.id("hunter"))).map(_.value) shouldBe Some(After.Rider("Hunter", "AU"))

      clear()
      run(After.save(client)).map(_.value) shouldBe Some(After.Rider("Jett", "AU"))
      Before.find(db) shouldBe List(guide.Machine("CRF450R", 450))
      Before.ridden(db) shouldBe List(guide.Machine("CRF450R", 450))
      run(After.tune(client)).map(_.value.cc) shouldBe Some(449)
      run(After.join(client))
      db.select(classOf[guide.Machine], SdkRecordId("machine", "crf450")) shouldBe Optional.of(guide.Machine("CRF450R", 448))
      db.select(classOf[guide.Rider], SdkRecordId("rider", "hunter")) shouldBe Optional.of(guide.Rider("Hunter", "AU"))
    }
  }

  "Stored records" should {

    "be the same for text, numbers, decimals, instants, durations, ids, lists, objects and links" in {
      db.create(SdkRecordId("entry", "sdk"), sdkEntry): Unit
      run(client.select(entries.id("sdk"))).map(_.value) shouldBe Some(entry)

      run(client.create(entries.id("ours"), entry)): Unit
      db.select(classOf[guide.Entry], SdkRecordId("entry", "ours")) shouldBe Optional.of(sdkEntry)
    }

    "hold a date and a local date-time of the SDK as datetimes, and a time as a duration" in {
      db.create(SdkRecordId("dates", "sdk"), guide.Dates(day, start, seen)): Unit
      val id = dates.id("sdk")
      kind(sql"SELECT VALUE day FROM ONLY $id") shouldBe "datetime"
      kind(sql"SELECT VALUE start FROM ONLY $id") shouldBe "duration"
      kind(sql"SELECT VALUE seen FROM ONLY $id") shouldBe "datetime"
      a[SurrealError.DecodingFailed] should be thrownBy run(client.select(plainDates.id("sdk")))
    }

    "be read and written the SDK's way by the codecs of the guide" in {
      db.create(SdkRecordId("dates", "again"), guide.Dates(day, start, seen)): Unit
      run(client.select(dates.id("again"))).map(_.value) shouldBe Some(Stored.Dates(day, start, seen))

      run(client.create(dates.id("ours"), Stored.Dates(day, start, seen))): Unit
      val id = dates.id("ours")
      kind(sql"SELECT VALUE day FROM ONLY $id") shouldBe "datetime"
      db.select(classOf[guide.Dates], SdkRecordId("dates", "ours")) shouldBe Optional.of(guide.Dates(day, start, seen))
    }

    "become real dates with a cast, or in a field of that type" in {
      db.create(SdkRecordId("cast_day", "1"), java.util.Map.of("day", day)): Unit
      sdk("UPDATE cast_day SET day = <date> day")
      val id = RecordId[PlainDay]("cast_day", "1")
      run(client.select(id)).map(_.value) shouldBe Some(PlainDay(day))

      sdk("DEFINE TABLE typed_day")
      sdk("DEFINE FIELD day ON typed_day TYPE date")
      db.create(SdkRecordId("typed_day", "1"), java.util.Map.of("day", day)): Unit
      run(client.select(typedDays.id("1"))).map(_.value) shouldBe Some(PlainDay(day))
    }

    "have a NULL for an empty Optional and no field for a null" in {
      db.create(SdkRecordId("notes", "sdk"), guide.Notes(Optional.empty(), null)): Unit
      run(client.select(exactNotes.id("sdk"))).map(_.value) shouldBe Some(ExactNotes(Nullable.Null, Nullable.None))
      run(client.select(notes.id("sdk"))).map(_.value) shouldBe Some(Notes(None, None))

      run(client.create(notes.id("ours"), Notes(None, None))): Unit
      run(client.select(exactNotes.id("ours"))).map(_.value) shouldBe Some(ExactNotes(Nullable.None, Nullable.None))
      db.select(classOf[guide.Notes], SdkRecordId("notes", "ours")) shouldBe Optional.of(guide.Notes(Optional.empty(), null))
    }

    "have no field where the SDK was given an enum" in {
      db.create(SdkRecordId("badge", "1"), guide.Badge("first", guide.Level.GOLD)): Unit
      run(client.query[SurrealValue](sql"SELECT VALUE level FROM ONLY badge:1").value) shouldBe SurrealValue.NoneVal
    }

    "keep sized numbers and sets only when surreal4s writes them" in {
      db.create(SdkRecordId("sizes", "sdk"), guide.Sizes(12, 0.5f, java.util.Set.of("mx"))): Unit
      run(client.create(sizes.id("ours"), Sizes(12, 0.5f, Set("mx")))): Unit
      val kinds = List("sdk", "ours").map { key =>
        val id = sizes.id(key)
        List(
          kind(sql"SELECT VALUE laps FROM ONLY $id"),
          kind(sql"SELECT VALUE ratio FROM ONLY $id"),
          kind(sql"SELECT VALUE tags FROM ONLY $id"),
        )
      }
      kinds shouldBe List(List("int", "float", "array"), List("i16", "f32", "set"))
      run(client.select(plainSizes.id("sdk"))).map(_.value) shouldBe Some(PlainSizes(12, 0.5, Vector("mx")))
      run(client.select(sizes.id("sdk"))).map(_.value) shouldBe Some(Sizes(12, 0.5f, Set("mx")))
      db.select(classOf[guide.Sizes], SdkRecordId("sizes", "ours")) shouldBe Optional.of(guide.Sizes(12, 0.5f, java.util.Set.of("mx")))
    }
  }

  "What differs" should {

    "be a failed statement: hidden until take there, an error of the effect here" in {
      val answer = db.query("THROW 'no'")
      a[ThrownException] should be thrownBy answer.take(0)
      a[SurrealError.Thrown] should be thrownBy run(client.execute(sql"THROW 'no'"))
    }

    "be an update of a missing record: an exception there, None here" in {
      sdk("CREATE machine:present SET model = 'KX250', cc = 250")
      a[SurrealException] should be thrownBy
        db.update(SdkRecordId("machine", "absent"), UpType.CONTENT, guide.Machine("KX250", 250))
      run(client.update(After.machines.id("absent"), After.Machine("KX250", 250))) shouldBe None
    }

    "be a missing number: zero there, an error here" in {
      sdk("CREATE machine:bare SET model = 'KX250'")
      db.select(classOf[guide.Machine], SdkRecordId("machine", "bare")) shouldBe Optional.of(guide.Machine("KX250", 0))
      a[SurrealError.DecodingFailed] should be thrownBy run(client.select(After.machines.id("bare")))
    }

    "not be a taken id, which both report" in {
      sdk("CREATE rider:taken SET name = 'Chase', country = 'US'")
      a[AlreadyExistsException] should be thrownBy
        db.create(SdkRecordId("rider", "taken"), guide.Rider("Chase", "US"))
      a[SurrealError.AlreadyExists] should be thrownBy
        run(client.create(After.riders.id("taken"), After.Rider("Chase", "US")))
    }
  }
