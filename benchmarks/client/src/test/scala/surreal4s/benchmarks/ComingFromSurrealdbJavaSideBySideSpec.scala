package surreal4s.benchmarks

import java.nio.file.{Files, Path}

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

object ComingFromSurrealdbJavaSideBySideSpec:

  // format: off
  object Before:
    import scala.util.Using

    import com.surrealdb.signin.RootCredential
    import com.surrealdb.{RecordId, Surreal, UpType}

    import surreal4s.benchmarks.guide.{Machine, Rider, Rode}

    import scala.jdk.CollectionConverters.given

    def connect(uri: String) =
      val db = Surreal()
      db.connect(uri)
      db.signin(RootCredential("root", "root"))
      db.useNs("main").useDb("main")

    def save(db: Surreal) =
      val jett = RecordId("rider", "jett")
      val crf  = RecordId("machine", "crf450")

      db.create(classOf[Rider], jett, Rider("Jett", "AU"))
      db.create(classOf[Machine], crf, Machine("CRF450R", 450))
      db.relate(jett, "rode", crf, Rode(2026))
      db.select(classOf[Rider], jett)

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

    def watch(db: Surreal) =
      Using.resource(db.selectLive("rider")) { live =>
        Iterator
          .continually(live.next())
          .takeWhile(_.isPresent)
          .foreach(change => println(change.get.getAction))
      }
  end Before

  object After:
    import cats.effect.IO

    import surreal4s.*
    import surreal4s.codec.SurrealCodec
    import surreal4s.runtime.cats.{CatsStream, SurrealClientResource}

    import surreal4s.runtime.cats.CatsInstances.given

    type Client = SurrealClient[IO, CatsStream[IO]]

    final case class Rider(name: String, country: String)
        derives SurrealCodec
    final case class Machine(model: String, cc: Int)
        derives SurrealCodec
    final case class Rode(season: Int) derives SurrealCodec

    val riders   = Table[Rider]("rider")
    val machines = Table[Machine]("machine")
    val rode     = Edge[Rider, Rode, Machine]("rode")

    def connect(uri: String) =
      val settings = ClientSettings
        .of(s"$uri/ns/main/db/main/rpc")
        .withRootAuth("root", "root")
      SurrealClientResource[IO](settings)

    def save(client: Client) =
      val jett = riders.id("jett")
      val crf  = machines.id("crf450")

      for
        _     <- client.create(jett, Rider("Jett", "AU"))
        _     <- client.create(crf, Machine("CRF450R", 450))
        _     <- client.relate(jett, rode, crf, Rode(2026))
        found <- client.select(jett)
      yield found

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

    def watch(client: Client) =
      client
        .live(riders)
        .stream
        .evalMap(change => IO.println(change))
        .compile
        .drain
  end After

  object Together:
    import cats.effect.{IO, Resource}
    import cats.syntax.all.*
    import com.surrealdb.Surreal
    import com.surrealdb.signin.RootCredential

    import surreal4s.ClientSettings
    import surreal4s.runtime.cats.SurrealClientResource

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
  end Together

  object Stored:
    import java.time.{Duration, Instant, LocalDate, LocalDateTime, LocalTime, ZoneOffset}

    import surreal4s.codec.SurrealCodec

    given date: SurrealCodec[LocalDate] =
      SurrealCodec[Instant].imap(_.atZone(ZoneOffset.UTC).toLocalDate)(_.atStartOfDay(ZoneOffset.UTC).toInstant)

    given dateTime: SurrealCodec[LocalDateTime] =
      SurrealCodec[Instant].imap(LocalDateTime.ofInstant(_, ZoneOffset.UTC))(_.toInstant(ZoneOffset.UTC))

    given time: SurrealCodec[LocalTime] =
      SurrealCodec[Duration].imap(LocalTime.MIDNIGHT.plus(_))(time => Duration.ofNanos(time.toNanoOfDay))

    final case class Dates(day: LocalDate, start: LocalTime, seen: LocalDateTime) derives SurrealCodec
  end Stored
  // format: on

  private val guide = Path.of("docs", "coming-from-surrealdb-java.md")
  private val tests = Path.of("benchmarks", "client", "src", "test")
  private val spec  = tests.resolve(Path.of("scala", "surreal4s", "benchmarks", "ComingFromSurrealdbJavaSideBySideSpec.scala"))
  private val beans = tests.resolve(Path.of("java", "surreal4s", "benchmarks", "guide"))

  private def lines(text: String): List[String] = text.linesIterator.map(_.trim).filter(_.nonEmpty).toList

  private def program(name: String): List[String] =
    lines(Files.readString(spec)).dropWhile(_ != s"object $name:").takeWhile(_ != s"end $name")

  private def records: List[String] =
    List("Rider", "Machine", "Rode").flatMap(name => lines(Files.readString(beans.resolve(s"$name.java"))))

  private def examples(fence: String): List[String] =
    raw"(?s)```$fence\r?\n(.*?)```".r.findAllMatchIn(Files.readString(guide)).map(_.group(1)).toList

  private def missing(fence: String, code: List[String]): List[String] =
    examples(fence).flatMap(_.split(raw"\r?\n\r?\n")).filterNot(part => code.containsSlice(lines(part)))

end ComingFromSurrealdbJavaSideBySideSpec

final class ComingFromSurrealdbJavaSideBySideSpec extends AnyWordSpec, Matchers:
  import ComingFromSurrealdbJavaSideBySideSpec.{examples, missing, program, records}

  "the guide's examples" should {

    "come in pairs" in {
      examples("scala sdk") should not be empty
      examples("scala surreal4s") should have size (examples("scala sdk").size + examples("java").size)
      examples("scala together") should have size 1
      examples("scala stored") should have size 1
    }

    "be the Java records compiled here" in {
      missing("java", records) shouldBe empty
    }

    "be the SDK's code compiled here" in {
      missing("scala sdk", program("Before")) shouldBe empty
    }

    "be the surreal4s code compiled here" in {
      missing("scala surreal4s", program("After")) shouldBe empty
    }

    "be the code compiled here where both clients are used" in {
      missing("scala together", program("Together")) shouldBe empty
    }

    "be the codecs compiled here for the dates of the SDK" in {
      missing("scala stored", program("Stored")) shouldBe empty
    }
  }
