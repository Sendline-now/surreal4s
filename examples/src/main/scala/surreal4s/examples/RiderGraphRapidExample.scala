package surreal4s.examples

import rapid.Task

import surreal4s.*
import surreal4s.runtime.rapid.*
import surreal4s.codec.SurrealCodec

object RiderGraphRapidExample:

  final case class Rider(name: String, country: String) derives SurrealCodec
  final case class Machine(model: String, cc: Int) derives SurrealCodec
  final case class Rode(season: Int) derives SurrealCodec

  val riders   = Table[Rider]("rider")
  val machines = Table[Machine]("machine")
  val rode     = Edge[Rider, Rode, Machine]("rode")

  def program(settings: ClientSettings): Task[Vector[Record[Machine]]] =
    SurrealClientResource(settings) { client =>
      for
        jett  <- client.create(riders.id("jett"), Rider("Jett Lawrence", "AU"))
        crf   <- client.create(machines.id("crf450"), Machine("CRF450R", 450))
        _     <- client.relate(jett.id, rode, crf.id, Rode(season = 2026))
        bikes <- client.select(jett.id -> rode -> machines).all
      yield bikes
    }
