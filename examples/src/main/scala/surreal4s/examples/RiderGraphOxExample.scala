package surreal4s.examples

import ox.supervised

import surreal4s.*
import surreal4s.runtime.ox.*
import surreal4s.codec.SurrealCodec

object RiderGraphOxExample:

  final case class Rider(name: String, country: String) derives SurrealCodec
  final case class Machine(model: String, cc: Int) derives SurrealCodec
  final case class Rode(season: Int) derives SurrealCodec

  val riders   = Table[Rider]("rider")
  val machines = Table[Machine]("machine")
  val rode     = Edge[Rider, Rode, Machine]("rode")

  def program(settings: ClientSettings): Vector[Record[Machine]] =
    supervised {
      val client = SurrealClientResource(settings)
      val jett   = client.create(riders.id("jett"), Rider("Jett Lawrence", "AU"))
      val crf    = client.create(machines.id("crf450"), Machine("CRF450R", 450))
      val _      = client.relate(jett.id, rode, crf.id, Rode(season = 2026))
      client.select(jett.id -> rode -> machines).all
    }
