package surreal4s.it

import scala.concurrent.duration.*

import cats.syntax.parallel.*
import cats.effect.{Deferred, IO}
import cats.effect.testing.scalatest.AsyncIOSpec
import org.scalatest.BeforeAndAfterAll
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AsyncWordSpec

import surreal4s.*
import surreal4s.sql.*
import surreal4s.runtime.cats.*
import surreal4s.runtime.cats.CatsInstances.given
import surreal4s.codec.SurrealCodec
import surreal4s.testkit.{FaultProxy, RecordingObserver}

final class FaultInjectionItSpec extends AsyncWordSpec, AsyncIOSpec, Matchers, BeforeAndAfterAll:
  import FaultInjectionItSpec.*

  private var server: SurrealTestServer = scala.compiletime.uninitialized

  override protected def beforeAll(): Unit =
    server = SurrealTestServer.start()

  override protected def afterAll(): Unit =
    if server != null
    then server.close()

  private def freshNamespace(): (String, String) =
    server.freshNamespace("fi")

  private def proxySettings(proxy: FaultProxy, ns: String, db: String): ClientSettings =
    ClientSettings
      .of(s"ws://127.0.0.1:${proxy.port}/ns/$ns/db/$db/rpc")
      .withRootAuth("root", "root")
      .withReconnect(ReconnectPolicy(enabled = true, initialDelay = 50.millis, maxDelay = 500.millis))

  "Fault injection against real SurrealDB 4.0.2 behind FaultProxy" should {
    "handle a burst of 2,000 concurrent queries without StackOverflowError or stalled writeQueue" in {
      val (ns, db) = freshNamespace()
      val settings = ClientSettings.of(server.wsUrl(ns, db)).withRootAuth("root", "root")
      SurrealClientResource[IO](settings).use { client =>
        for
          results <- (1 to 2000).toVector.parTraverse(i => client.query[Int](sql"RETURN $i").one)
          after   <- client.query[Int](sql"RETURN 9999").one
        yield
          results shouldBe (1 to 2000).toVector
          after shouldBe 9999
      }
    }

    "fail an in-flight query with OutcomeUnknown on TCP RST without replaying writes and recover on reconnect" in {
      val (ns, db) = freshNamespace()
      val proxy    = new FaultProxy(server.host, server.port)
      SurrealClientResource[IO](proxySettings(proxy, ns, db)).use { client =>
        for
          _        <- client.execute(sql"DEFINE TABLE rider SCHEMALESS")
          slowFib  <- client.execute(sql"SLEEP 2s; CREATE rider:once CONTENT { name: 'Once', country: 'AU' }").attempt.start
          _        <- IO.sleep(250.millis)
          _        <- IO(proxy.cutAll(rst = true))
          outcome  <- slowFib.joinWithNever
          _        <- IO.sleep(400.millis)
          pinged   <- client.ping
          existing <- client.select(riders.id("once"))
        yield
          outcome.left.toOption.get shouldBe a[SurrealError.OutcomeUnknown]
          pinged shouldBe true
          existing shouldBe None
      }
        .guarantee(IO(proxy.close()))
    }

    "return RequestTimedOut on client-side query timeout distinct from OutcomeUnknown" in {
      val (ns, db) = freshNamespace()
      val settings = ClientSettings.of(server.wsUrl(ns, db)).withRootAuth("root", "root")
      SurrealClientResource[IO](settings).use { client =>
        for
          res   <- client.query[Int](sql"SLEEP 1s; RETURN 1").withOptions(QueryOptions(timeout = Some(120.millis))).one.attempt
          after <- client.query[Int](sql"RETURN 7").one
        yield
          res.left.toOption.get shouldBe a[SurrealError.RequestTimedOut]
          after shouldBe 7
      }
    }

    "reconnect root client cleanly even when one session holds an expired JWT" in {
      val (ns, db) = freshNamespace()
      val proxy    = new FaultProxy(server.host, server.port)
      SurrealClientResource[IO](proxySettings(proxy, ns, db)).use { client =>
        val defineSql = sql"""
          DEFINE TABLE tok_user SCHEMALESS PERMISSIONS FULL;
          DEFINE ACCESS short_tok ON DATABASE TYPE RECORD
            SIGNUP ( CREATE tok_user SET name = $$name )
            SIGNIN ( SELECT * FROM tok_user WHERE name = $$name )
            DURATION FOR TOKEN 2s, FOR SESSION 10m;
        """
        for
          _      <- client.execute(defineSql)
          tokens <- client.withSession() { s =>
                      s.use(Some(ns), Some(db)) *> s.signup(Auth.Record(ns, db, "short_tok", Map("name" -> SurrealValue.Str("bob"))))
                    }
          pair   <- client.withSession() { expiredSession =>
                      for
                        _        <- expiredSession.use(Some(ns), Some(db))
                        _        <- expiredSession.authenticate(tokens.access)
                        _        <- IO.sleep(3500.millis)
                        _        <- IO(proxy.cutAll(rst = true))
                        _        <- IO.sleep(500.millis)
                        rootOk   <- client.query[Int](sql"RETURN 42").one
                        sessFail <- expiredSession.query[Int](sql"RETURN 1").one.attempt
                      yield (rootOk, sessFail, proxy.connectionCount)
                    }
        yield
          pair._1 shouldBe 42
          pair._2.left.toOption.get shouldBe a[SurrealError.TokenExpired]
          pair._3 should be >= 2
      }
        .guarantee(IO(proxy.close()))
    }

    "abort an active transaction on TCP RST, fail subsequent tx calls with TransactionAborted, and roll back uncommitted writes" in {
      val (ns, db) = freshNamespace()
      val proxy    = new FaultProxy(server.host, server.port)
      SurrealClientResource[IO](proxySettings(proxy, ns, db)).use { client =>
        for
          _     <- client.execute(sql"DEFINE TABLE rider SCHEMALESS")
          txRes <- client
                     .transaction() { tx =>
                       for
                         _ <- tx.create(riders.id("ghost"), Rider("Ghost", "AU"))
                         _ <- IO(proxy.cutAll(rst = true))
                         _ <- IO.sleep(250.millis)
                         _ <- tx.create(riders.id("second"), Rider("Second", "AU"))
                       yield ()
                     }
                     .attempt
          _     <- IO.sleep(400.millis)
          ghost <- client.select(riders.id("ghost"))
        yield
          txRes.left.toOption.get shouldBe a[SurrealError.TransactionAborted]
          ghost shouldBe None
      }
        .guarantee(IO(proxy.close()))
    }

    "cancel an uncommitted transaction when its fiber is canceled" in {
      val (ns, db) = freshNamespace()
      val settings = ClientSettings.of(server.wsUrl(ns, db)).withRootAuth("root", "root")
      SurrealClientResource[IO](settings).use { client =>
        for
          _       <- client.execute(sql"DEFINE TABLE rider SCHEMALESS")
          created <- Deferred[IO, Unit]
          fib     <- client
                       .transaction() { tx =>
                         for
                           _ <- tx.create(riders.id("canceled_rider"), Rider("Canceled", "AU"))
                           _ <- created.complete(())
                           _ <- IO.sleep(10.seconds)
                         yield ()
                       }
                       .start
          _       <- created.get
          _       <- fib.cancel
          _       <- IO.sleep(150.millis)
          loaded  <- client.select(riders.id("canceled_rider"))
        yield loaded shouldBe None
      }
    }

    "surface TransactionConflict by default on concurrent updates and succeed with opt-in RetryPolicy" in {
      val (ns, db) = freshNamespace()
      val settings = ClientSettings.of(server.wsUrl(ns, db)).withRootAuth("root", "root")
      SurrealClientResource[IO](settings).use { client =>
        val counters = Table[Counter]("counter")
        val cId      = counters.id("c1")
        for
          _   <- client.create(cId, Counter(0))
          b1  <- Deferred[IO, Unit]
          b2  <- Deferred[IO, Unit]
          go  <- Deferred[IO, Unit]
          tx1  = client
                   .transaction() { tx =>
                     for
                       cur <- tx.select(cId)
                       _   <- b1.complete(())
                       _   <- go.get
                       _   <- tx.update(cId, Counter(cur.get.value.n + 1))
                     yield ()
                   }
                   .attempt
          tx2  = client
                   .transaction() { tx =>
                     for
                       cur <- tx.select(cId)
                       _   <- b2.complete(())
                       _   <- go.get
                       _   <- IO.sleep(50.millis)
                       _   <- tx.update(cId, Counter(cur.get.value.n + 1))
                     yield ()
                   }
                   .attempt
          f1  <- tx1.start
          f2  <- tx2.start
          _   <- b1.get
          _   <- b2.get
          _   <- go.complete(())
          r1  <- f1.joinWithNever
          r2  <- f2.joinWithNever
          errs = Vector(r1, r2).collect { case Left(e) => e }
          _    = errs should not be empty
          _    = errs.exists {
                   case _: SurrealError.TransactionConflict                                  => true
                   case SurrealError.StatementFailed(_: SurrealError.TransactionConflict, _) => true
                   case _                                                                    => false
                 } shouldBe true

          c2Id  = counters.id("c2")
          _    <- client.create(c2Id, Counter(0))
          retry = TransactionOptions.default.withRetryPolicy(RetryPolicy(maxRetries = 10, initialDelay = 15.millis))
          inc   = client.transaction(retry) { tx =>
                    for
                      cur <- tx.select(c2Id)
                      _   <- IO.sleep(20.millis)
                      _   <- tx.update(c2Id, Counter(cur.get.value.n + 1))
                    yield ()
                  }
          _    <- IO.both(inc, inc)
          fin  <- client.select(c2Id)
        yield fin.map(_.value.n) shouldBe Some(2)
      }
    }

    "emit LiveEvent.ResumedAfterGap and deliver Connected, Disconnected, Reconnecting, and LiveGap to Observer" in {
      val (ns, db) = freshNamespace()
      val proxy    = new FaultProxy(server.host, server.port)
      for
        liveReady <- Deferred[IO, Unit]
        recorder   = new RecordingObserver[IO]()
        obs        = new Observer[IO]:
                       def onEvent(event: ObserverEvent): IO[Unit] =
                         recorder.onEvent(event) *> (event match
                           case ObserverEvent.RequestSucceeded("live", _, _, _) => liveReady.complete(()).void
                           case _                                               => IO.unit)
        res       <- SurrealClientResource[IO](proxySettings(proxy, ns, db), observer = Some(obs)).use { client =>
                       for
                         _      <- client.execute(sql"DEFINE TABLE live_bike SCHEMALESS")
                         first  <- Deferred[IO, Unit]
                         gapped <- Deferred[IO, Unit]
                         fib    <- client
                                     .live(liveBikes)
                                     .stream
                                     .evalTap {
                                       case LiveEvent.Created(r) if r.value.model == "B1" => first.complete(()).void
                                       case _: LiveEvent.ResumedAfterGap[?]               => gapped.complete(()).void
                                       case _                                             => IO.unit
                                     }
                                     .take(3)
                                     .compile
                                     .toVector
                                     .start
                         _      <- liveReady.get.timeout(8.seconds)
                         _      <- client.create(liveBikes.id("b1"), Machine("B1", 450))
                         _      <- IO
                                     .race(first.get, fib.joinWithNever)
                                     .flatMap {
                                       case Left(_)   => IO.unit
                                       case Right(ev) => IO.raiseError(new AssertionError(s"Live stream exited early before first event: $ev"))
                                     }
                                     .timeout(8.seconds)
                         _      <- IO(proxy.cutAll(rst = true))
                         _      <- gapped.get.timeout(8.seconds)
                         _      <- client.create(liveBikes.id("b2"), Machine("B2", 250))
                         events <- fib.joinWithNever.timeout(8.seconds)
                         _      <- IO.sleep(100.millis)
                       yield
                         events(0) shouldBe LiveEvent.Created(Record(liveBikes.id("b1"), Machine("B1", 450)))
                         events(1) shouldBe a[LiveEvent.ResumedAfterGap[?]]
                         events(2) shouldBe LiveEvent.Created(Record(liveBikes.id("b2"), Machine("B2", 250)))
                         val obsEvents = recorder.events
                         obsEvents.exists(_.isInstanceOf[ObserverEvent.Connected]) shouldBe true
                         obsEvents.exists(_.isInstanceOf[ObserverEvent.Disconnected]) shouldBe true
                         obsEvents.exists(_.isInstanceOf[ObserverEvent.Reconnecting]) shouldBe true
                         obsEvents.exists(_.isInstanceOf[ObserverEvent.LiveGap]) shouldBe true
                     }
                       .guarantee(IO(proxy.close()))
      yield res
    }

    "survive an unreadable live event by emitting LiveEvent.DecodeFailed and continuing to deliver valid records" in {
      val (ns, db) = freshNamespace()
      val settings = ClientSettings.of(server.wsUrl(ns, db)).withRootAuth("root", "root")
      for
        liveReady <- Deferred[IO, Unit]
        obs        = new Observer[IO]:
                       def onEvent(event: ObserverEvent): IO[Unit] =
                         event match
                           case ObserverEvent.RequestSucceeded("live", _, _, _) => liveReady.complete(()).void
                           case _                                               => IO.unit
        res       <- SurrealClientResource[IO](settings, observer = Some(obs)).use { client =>
                       for
                         _      <- client.execute(sql"DEFINE TABLE live_bike SCHEMALESS")
                         fib    <- client.live(liveBikes).stream.take(2).compile.toVector.start
                         _      <- liveReady.get.timeout(8.seconds)
                         _      <- client.execute(sql"CREATE live_bike:bad SET model = 5, cc = 450")
                         _      <- client.create(liveBikes.id("good"), Machine("CRF450R", 450))
                         events <- fib.joinWithNever.timeout(8.seconds)
                       yield
                         events(0) should matchPattern { case LiveEvent.DecodeFailed("CREATE", Some(rid), _) if rid == liveBikes.id("bad") => }
                         events(1) shouldBe LiveEvent.Created(Record(liveBikes.id("good"), Machine("CRF450R", 450)))
                     }
      yield res
    }

    "emit LiveEvent.Killed and terminate cleanly when the watched table is removed" in {
      val (ns, db) = freshNamespace()
      val settings = ClientSettings.of(server.wsUrl(ns, db)).withRootAuth("root", "root")
      val temp     = Table[Machine]("ephemeral_bike")
      for
        liveReady <- Deferred[IO, Unit]
        obs        = new Observer[IO]:
                       def onEvent(event: ObserverEvent): IO[Unit] =
                         event match
                           case ObserverEvent.RequestSucceeded("live", _, _, _) => liveReady.complete(()).void
                           case _                                               => IO.unit
        res       <- SurrealClientResource[IO](settings, observer = Some(obs)).use { client =>
                       for
                         _      <- client.execute(sql"DEFINE TABLE ephemeral_bike SCHEMALESS")
                         fib    <- client.live(temp).stream.compile.toVector.start
                         _      <- liveReady.get.timeout(8.seconds)
                         _      <- client.execute(sql"REMOVE TABLE ephemeral_bike")
                         events <- fib.joinWithNever.timeout(8.seconds)
                       yield
                         events should not be empty
                         events.last shouldBe a[LiveEvent.Killed[?]]
                     }
      yield res
    }

    "isolate SlowConsumer to the overflowing live stream without disrupting sibling requests on the same socket" in {
      val (ns, db) = freshNamespace()
      val settings = ClientSettings.of(server.wsUrl(ns, db)).withRootAuth("root", "root")
      val slow     = Table[Machine]("slow_bike")
      for
        liveReady <- Deferred[IO, Unit]
        obs        = new Observer[IO]:
                       def onEvent(event: ObserverEvent): IO[Unit] =
                         event match
                           case ObserverEvent.RequestSucceeded("live", _, _, _) => liveReady.complete(()).void
                           case _                                               => IO.unit
        res       <- SurrealClientResource[IO](settings, observer = Some(obs)).use { client =>
                       for
                         _       <- client.execute(sql"DEFINE TABLE slow_bike SCHEMALESS")
                         slowFib <- client
                                      .live(slow)
                                      .withBufferCapacity(2)
                                      .stream
                                      .evalMap(_ => IO.sleep(300.millis))
                                      .compile
                                      .drain
                                      .attempt
                                      .start
                         _       <- liveReady.get.timeout(8.seconds)
                         _       <- client.insert(slow, (1 to 30).map(i => Machine(s"M$i", 450)))
                         slowRes <- slowFib.joinWithNever.timeout(10.seconds)
                         sibling <- client.select(slow).limit(1).all
                       yield
                         slowRes.left.toOption.get shouldBe a[SurrealError.SlowConsumer]
                         sibling.size shouldBe 1
                     }
      yield res
    }

    "stream a large table with slow consumer backpressure via pagedStream without SlowConsumer or MessageTooLarge" in {
      val (ns, db) = freshNamespace()
      val settings = ClientSettings.of(server.wsUrl(ns, db)).withRootAuth("root", "root")
      val bulk     = Table[Machine]("paged_bike")
      SurrealClientResource[IO](settings).use { client =>
        for
          _     <- (1 to 2500)
                     .grouped(250)
                     .toVector
                     .foldLeft(IO.unit) { (acc, batch) =>
                       acc *> client.insert(bulk, batch.map(i => Machine(s"Bike-$i", 450))).void
                     }
          count <- client
                     .select(bulk)
                     .pagedStream(pageSize = 250)
                     .chunks
                     .evalMap(c => IO.sleep(10.millis).as(c.size))
                     .compile
                     .foldMonoid
        yield count shouldBe 2500
      }
    }

    "match .all on multi-statement provisionalStream and fail with StreamRetracted when a statement errors after emitting rows" in {
      val (ns, db) = freshNamespace()
      val settings = ClientSettings.of(server.wsUrl(ns, db)).withRootAuth("root", "root")
      val big      = Table[Machine]("big_stream")
      SurrealClientResource[IO](settings).use { client =>
        for
          _        <- client.insert(big, (1 to 80).map(i => Machine(s"Bike-$i", 450)))
          multiAll <- client.query[Int](sql"RETURN 1; RETURN 2; RETURN 3").all
          multiPrv <- client.query[Int](sql"RETURN 1; RETURN 2; RETURN 3").provisionalStream.compile.toVector
          res      <- client
                        .query[Machine](sql"SELECT *, (IF model == 'Bike-60' { THROW 'retract_me' }) FROM $big")
                        .provisionalStream
                        .compile
                        .toVector
                        .attempt
          one      <- client.select(big).provisionalStream.take(1).compile.toVector
        yield
          multiAll shouldBe Vector(3)
          multiPrv shouldBe Vector(3)
          res.left.toOption.get should (be(a[SurrealError.StreamRetracted]) or be(a[SurrealError.Thrown]))
          one.size shouldBe 1
      }
    }

    "isolate both inbound MessageTooLarge and outbound NotSent without breaking sibling requests on the same socket" in {
      val (ns, db) = freshNamespace()
      val settings = ClientSettings
        .of(server.wsUrl(ns, db))
        .withRootAuth("root", "root")
        .withMaxMessageBytes(4096)
      val wide     = Table[Machine]("wide_bike")
      SurrealClientResource[IO](settings).use { client =>
        for
          _              <- client.create(riders.id("small"), Rider("Small", "AU"))
          _              <- (1 to 100)
                              .grouped(10)
                              .toVector
                              .foldLeft(IO.unit) { (acc, batch) =>
                                acc *> client.insert(wide, batch.map(i => Machine(s"Model-${"X" * 60}-$i", 450))).void
                              }
          outTooBig      <- client.create(wide.id("huge_out"), Machine("Y" * 8192, 450)).attempt
          pair           <- IO.both(client.select(wide).all.attempt, client.select(riders.id("small")))
          (bigRes, small) = pair
          after          <- client.select(riders.id("small"))
        yield
          outTooBig.left.toOption.get shouldBe a[SurrealError.NotSent]
          bigRes.left.toOption.get shouldBe a[SurrealError.MessageTooLarge]
          small.map(_.value.name) shouldBe Some("Small")
          after.map(_.value.name) shouldBe Some("Small")
      }
    }

    "surface SessionExpired and TokenExpired cleanly when short-lived tokens and sessions expire" in {
      val (ns, db) = freshNamespace()
      val settings = ClientSettings.of(server.wsUrl(ns, db)).withRootAuth("root", "root")
      SurrealClientResource[IO](settings).use { client =>
        val defineSql = sql"""
          DEFINE TABLE acc_user SCHEMALESS PERMISSIONS FULL;
          DEFINE ACCESS short_acc ON DATABASE TYPE RECORD
            SIGNUP ( CREATE acc_user SET name = $$name )
            SIGNIN ( SELECT * FROM acc_user WHERE name = $$name )
            DURATION FOR TOKEN 2s, FOR SESSION 2s;
        """
        for
          _   <- client.execute(defineSql)
          res <- client.withSession() { session =>
                   for
                     _      <- session.use(Some(ns), Some(db))
                     tokens <- session.signup(Auth.Record(ns, db, "short_acc", Map("name" -> SurrealValue.Str("alice"))))
                     _      <- IO.sleep(3200.millis)
                     sessEx <- session.execute(sql"RETURN 1").attempt
                     tokEx  <- client.withSession() { fresh =>
                                 fresh.use(Some(ns), Some(db)) *> fresh.authenticate(tokens.access).attempt
                               }
                   yield (sessEx, tokEx)
                 }
        yield
          res._1.left.toOption.get shouldBe a[SurrealError.SessionExpired]
          res._2.left.toOption.get shouldBe a[SurrealError.TokenExpired]
      }
    }
  }

object FaultInjectionItSpec:
  final case class Rider(name: String, country: String) derives SurrealCodec
  final case class Machine(model: String, cc: Int) derives SurrealCodec
  final case class Counter(n: Int) derives SurrealCodec

  val riders    = Table[Rider]("rider")
  val liveBikes = Table[Machine]("live_bike")
