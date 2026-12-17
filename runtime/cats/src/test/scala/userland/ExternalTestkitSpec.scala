package userland

import java.util.UUID

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import surreal4s.*
import surreal4s.sql.*
import surreal4s.codec.SurrealCodec
import surreal4s.runtime.cats.CatsInstances.given
import surreal4s.testkit.*

final class ExternalTestkitSpec extends AnyWordSpec, Matchers:
  import ExternalTestkitSpec.*

  "surreal4s-testkit from an external user package" should {
    "compile and execute ScriptedTransport RPCs, query_stream, live notifications, and Observer without internal imports" in {
      val transport = new ScriptedTransport()
      val observer  = new RecordingObserver[IO]()
      val client    = transport.client[IO, surreal4s.runtime.cats.CatsStream[IO]](Some(observer))

      transport.onMethod("query") { req =>
        req.params.headOption match
          case Some(SurrealValue.Str(_)) =>
            Right(ScriptedTransport.okQueryResult(SurrealValue.arr(SurrealValue.Int64(10L), SurrealValue.Int64(20L))))
          case _                         =>
            Right(ScriptedTransport.okQueryResult(SurrealValue.arr()))
      }

      val vec = client.query[Vector[Int]](sql"RETURN [10, 20]").value.unsafeRunSync()
      vec shouldBe Vector(10, 20)
      transport.recordedRequests.map(_.method) shouldBe Vector("query")

      transport.onQueryStream { (_, req, sink) =>
        req.method shouldBe "query_stream"
        sink.offer(ScriptedStreamFrame.Begin(1, 1)): Unit
        sink.offer(
          ScriptedStreamFrame.Rows(
            0,
            SurrealValue.arr(SurrealValue.obj("label" -> SurrealValue.Str("alpha"))),
          )
        ): Unit
        sink.offer(ScriptedStreamFrame.Finished(0, "1ms", None, single = false, error = None)): Unit
        sink.offer(ScriptedStreamFrame.End(1, "1ms", error = None)): Unit
        sink.complete()
      }
      val streamed = client.query[Item](sql"SELECT * FROM item").provisionalStream.compile.toVector.unsafeRunSync()
      streamed shouldBe Vector(Item("alpha"))

      val liveId = UUID.randomUUID()
      transport.onMethod("live")(_ => Right(SurrealValue.Uuid(liveId)))
      transport.pushLiveFrame(
        liveId,
        ScriptedTransport.liveNotification(
          liveId,
          "CREATE",
          Some(SurrealValue.obj("id" -> SurrealValue.RecordIdVal("item", RecordKey.Str("1")), "label" -> SurrealValue.Str("live-1"))),
        ),
      )
      transport.pushLiveFrame(liveId, ScriptedTransport.liveNotification(liveId, "KILLED", None))

      val events = client.live(items).stream.compile.toVector.unsafeRunSync()
      events shouldBe Vector(
        LiveEvent.Created(Record(items.id("1"), Item("live-1"))),
        LiveEvent.Killed(liveId),
      )

      observer.events.exists(_.isInstanceOf[ObserverEvent.RequestSent]) shouldBe true
    }
  }

object ExternalTestkitSpec:
  final case class Item(label: String) derives SurrealCodec
  val items = Table[Item]("item")
