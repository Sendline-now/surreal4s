package surreal4s.examples

import cats.effect.{IO, IOApp}

import surreal4s.*
import surreal4s.sql.*
import surreal4s.runtime.cats.*
import surreal4s.runtime.cats.CatsInstances.given
import surreal4s.codec.{SurrealCodec, SurrealDecoder}

object RiderGraphCatsExample extends IOApp.Simple:

  final case class Rider(name: String, country: String) derives SurrealCodec
  final case class Machine(model: String, cc: Int) derives SurrealCodec
  final case class Brand(name: String, country: String) derives SurrealCodec
  final case class Rode(season: Int) derives SurrealCodec
  final case class Podium(rider: String, wins: Long) derives SurrealDecoder

  val riders   = Table[Rider]("rider")
  val machines = Table[Machine]("machine")
  val brands   = Table[Brand]("brand")

  val rode   = Edge[Rider, Rode, Machine]("rode")
  val madeBy = Edge.label[Machine, Brand]("made_by")

  def run: IO[Unit] =
    val settings = ClientSettings
      .of("ws://localhost:8000/ns/main/db/main/rpc")
      .withRootAuth("root", "root")

    SurrealClientResource[IO](settings).use { client =>
      for
        jett  <- client.create(riders.id("jett"), Rider("Jett Lawrence", "AU"))
        crf   <- client.create(machines.id("crf450"), Machine("CRF450R", 450))
        honda <- client.create(brands.id("honda"), Brand("Honda", "JP"))
        _     <- client.relate(jett.id, rode, crf.id, Rode(season = 2026))
        _     <- client.relate(crf.id, madeBy, honda.id)
        bikes <- client.select(jett.id -> rode -> machines).all
        makes <- client.select(jett.id -> rode.where(_.season === 2026) -> machines -> madeBy -> brands).all
        back  <- client.select(honda.id -> madeBy.reverse -> machines -> rode.reverse -> riders).all
        stint <- client.select(jett.id -> rode).all
        uniq  <- client.select((jett.id -> rode -> machines).distinct).all
        _     <- IO.println(s"machines=$bikes brands=$makes back=$back stints=$stint unique=$uniq")
        au    <- client
                   .query[Podium](sql"SELECT name AS rider, count() AS wins FROM $riders WHERE country = ${"AU"} GROUP BY name")
                   .stream
                   .compile
                   .toVector
        _     <- IO.println(s"podiums=$au")
      yield ()
    }
