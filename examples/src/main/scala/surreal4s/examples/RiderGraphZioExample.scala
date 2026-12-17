package surreal4s.examples

import zio.{Scope, ZIO, ZIOAppDefault}

import surreal4s.*
import surreal4s.runtime.zio.*
import surreal4s.codec.SurrealCodec
import surreal4s.runtime.zio.ZioInstances.given

object RiderGraphZioExample extends ZIOAppDefault:

  final case class Rider(name: String, country: String) derives SurrealCodec
  final case class Machine(model: String, cc: Int) derives SurrealCodec
  final case class Rode(season: Int) derives SurrealCodec

  val riders   = Table[Rider]("rider")
  val machines = Table[Machine]("machine")
  val rode     = Edge[Rider, Rode, Machine]("rode")

  def run: ZIO[Scope, Throwable, Unit] =
    val settings = ClientSettings
      .of("ws://localhost:8000/ns/main/db/main/rpc")
      .withRootAuth("root", "root")

    for
      client <- SurrealClientResource(settings)
      jett   <- client.create(riders.id("jett"), Rider("Jett Lawrence", "AU"))
      crf    <- client.create(machines.id("crf450"), Machine("CRF450R", 450))
      _      <- client.relate(jett.id, rode, crf.id, Rode(season = 2026))
      bikes  <- client.select(jett.id -> rode -> machines).stream.runCollect
      _      <- ZIO.logInfo(s"ZIO traversed ${bikes.size} machine(s)")
    yield ()
