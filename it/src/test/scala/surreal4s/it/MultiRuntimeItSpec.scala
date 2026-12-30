package surreal4s.it

import scala.concurrent.duration.*

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import kyo.{Abort, AllowUnsafe, Async, Duration as KyoDuration, KyoApp, Scope as KyoScope, Sync}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec
import zio.{Duration as ZioDuration, Runtime as ZioRuntime, Unsafe as ZioUnsafe, ZIO}

import surreal4s.*
import surreal4s.codec.SurrealCodec
import surreal4s.testkit.FaultProxy

final class MultiRuntimeItSpec extends AnyWordSpec, Matchers, BeforeAndAfterAll:
  import MultiRuntimeItSpec.*

  private var server: SurrealTestServer = scala.compiletime.uninitialized

  override protected def beforeAll(): Unit =
    server = SurrealTestServer.start()

  override protected def afterAll(): Unit =
    if server != null
    then server.close()

  private def freshSettings(): ClientSettings =
    val (ns, db) = server.freshNamespace("mr")
    ClientSettings.of(server.wsUrl(ns, db)).withRootAuth("root", "root")

  private def proxySettings(proxy: FaultProxy): ClientSettings =
    val (ns, db) = server.freshNamespace("mr_fi")
    ClientSettings
      .of(s"ws://127.0.0.1:${proxy.port}/ns/$ns/db/$db/rpc")
      .withRootAuth("root", "root")
      .withReconnect(ReconnectPolicy(enabled = true, initialDelay = 50.millis, maxDelay = 500.millis))

  "All five effect runtimes against real SurrealDB 4.0.2" should {
    "write and traverse the rider -> machine graph on cats-effect + fs2" in {
      import surreal4s.runtime.cats.*
      import surreal4s.runtime.cats.CatsInstances.given

      val result = SurrealClientResource[IO](freshSettings()).use { client =>
        for
          jett  <- client.create(riders.id("jett"), Rider("Jett", "AU"))
          crf   <- client.create(machines.id("crf450"), Machine("CRF450R", 450))
          _     <- client.relate(jett.id, rode, crf.id, Rode(2026))
          bikes <- client.select(jett.id -> rode -> machines).stream.compile.toVector
        yield bikes
      }
        .unsafeRunSync()

      result shouldBe Vector(Record(machines.id("crf450"), Machine("CRF450R", 450)))
    }

    "write, traverse, rollback transactions, and recover from disconnect on ZIO + ZStream" in {
      import surreal4s.runtime.zio.*
      import surreal4s.runtime.zio.ZioInstances.given

      val proxy = new FaultProxy(server.host, server.port)
      try
        val prog   = ZIO.scoped {
          for
            client <- SurrealClientResource(proxySettings(proxy))
            jett   <- client.create(riders.id("jett"), Rider("Jett", "AU"))
            crf    <- client.create(machines.id("crf450"), Machine("CRF450R", 450))
            _      <- client.relate(jett.id, rode, crf.id, Rode(2026))
            bikes  <- client.select(jett.id -> rode -> machines).stream.runCollect.map(_.toVector)
            _      <- client
                        .transaction() { tx =>
                          tx.create(riders.id("rb"), Rider("RB", "AU")) *> ZIO.fail(new RuntimeException("abort"))
                        }
                        .ignore
            rb     <- client.select(riders.id("rb"))
            _      <- ZIO.succeed(proxy.cutAll(rst = true))
            _      <- ZIO.sleep(ZioDuration.fromScala(350.millis))
            pinged <- client.ping
          yield (bikes, rb, pinged)
        }
        val result = ZioUnsafe.unsafe { implicit u => ZioRuntime.default.unsafe.run(prog).getOrThrow() }
        result._1 shouldBe Vector(Record(machines.id("crf450"), Machine("CRF450R", 450)))
        result._2 shouldBe None
        result._3 shouldBe true
      finally proxy.close()
    }

    "write, traverse, use withAuthProvider, rollback transactions, and recover from disconnect on Kyo" in {
      import surreal4s.runtime.kyo.*
      import surreal4s.runtime.kyo.KyoInstances.given

      given AllowUnsafe = AllowUnsafe.embrace.danger
      val proxy         = new FaultProxy(server.host, server.port)
      try
        val baseSettings = proxySettings(proxy).withAuth(Auth.None)
        val authProvider = Sync.defer(Auth.Root("root", "root"): Auth)
        val prog         = KyoScope.run {
          for
            client <- SurrealClientResource.withAuthProvider(baseSettings, authProvider)
            jett   <- client.create(riders.id("jett"), Rider("Jett", "AU"))
            crf    <- client.create(machines.id("crf450"), Machine("CRF450R", 450))
            _      <- client.relate(jett.id, rode, crf.id, Rode(2026))
            bikes  <- client.select(jett.id -> rode -> machines).stream.run.map(_.toVector)
            _      <- Abort.recover[Throwable](_ => (), _ => ())(
                        client.transaction() { tx =>
                          tx.create(riders.id("rb"), Rider("RB", "AU")).map(_ => Abort.fail(new RuntimeException("abort")))
                        }
                      )
            rb     <- client.select(riders.id("rb"))
            _      <- Sync.defer(proxy.cutAll(rst = true))
            _      <- Async.sleep(KyoDuration.fromScala(350.millis))
            pinged <- client.ping
          yield (bikes, rb, pinged)
        }
        val result       = Sync.Unsafe.evalOrThrow(KyoApp.runAndBlock(KyoDuration.fromScala(15.seconds))(prog))
        result._1 shouldBe Vector(Record(machines.id("crf450"), Machine("CRF450R", 450)))
        result._2 shouldBe None
        result._3 shouldBe true
      finally proxy.close()
    }

    "write, traverse, rollback transactions, and recover from disconnect on Rapid" in {
      import rapid.Task
      import surreal4s.runtime.rapid.*
      import surreal4s.runtime.rapid.RapidInstances.given

      val proxy = new FaultProxy(server.host, server.port)
      try
        val result = SurrealClientResource(proxySettings(proxy)) { client =>
          for
            jett   <- client.create(riders.id("jett"), Rider("Jett", "AU"))
            crf    <- client.create(machines.id("crf450"), Machine("CRF450R", 450))
            _      <- client.relate(jett.id, rode, crf.id, Rode(2026))
            bikes  <- client.select(jett.id -> rode -> machines).stream.toVector
            _      <- client
                        .transaction() { tx =>
                          tx.create(riders.id("rb"), Rider("RB", "AU")).flatMap(_ => Task.error(new RuntimeException("abort")))
                        }
                        .handleError(_ => Task.unit)
            rb     <- client.select(riders.id("rb"))
            _      <- Task(proxy.cutAll(rst = true))
            _      <- Task.sleep(350.millis)
            pinged <- client.ping
          yield (bikes, rb, pinged)
        }.sync()

        result._1 shouldBe Vector(Record(machines.id("crf450"), Machine("CRF450R", 450)))
        result._2 shouldBe None
        result._3 shouldBe true
      finally proxy.close()
    }

    "write, traverse, use withAuthProvider, rollback transactions, and recover from disconnect on ox" in {
      import ox.supervised
      import surreal4s.runtime.ox.*
      import surreal4s.runtime.ox.OxInstances.given

      val proxy = new FaultProxy(server.host, server.port)
      try
        supervised {
          val client = SurrealClientResource.withAuthProvider(proxySettings(proxy).withAuth(Auth.None), Auth.Root("root", "root"))
          val jett   = client.create(riders.id("jett"), Rider("Jett", "AU"))
          val crf    = client.create(machines.id("crf450"), Machine("CRF450R", 450))
          val _      = client.relate(jett.id, rode, crf.id, Rode(2026))

          client.select(jett.id -> rode -> machines).stream.runToList() shouldBe List(Record(machines.id("crf450"), Machine("CRF450R", 450)))

          intercept[RuntimeException] {
            client.transaction() { tx =>
              val _ = tx.create(riders.id("rb"), Rider("RB", "AU"))
              throw new RuntimeException("abort")
            }
          }.getMessage shouldBe "abort"
          client.select(riders.id("rb")) shouldBe None

          proxy.cutAll(rst = true)
          Thread.sleep(350)
          client.ping shouldBe true
        }
      finally proxy.close()
    }
  }

object MultiRuntimeItSpec:
  final case class Rider(name: String, country: String) derives SurrealCodec
  final case class Machine(model: String, cc: Int) derives SurrealCodec
  final case class Rode(season: Int) derives SurrealCodec

  val riders   = Table[Rider]("rider")
  val machines = Table[Machine]("machine")
  val rode     = Edge[Rider, Rode, Machine]("rode")
