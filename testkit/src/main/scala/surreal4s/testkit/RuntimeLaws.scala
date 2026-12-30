package surreal4s.testkit

import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

import scala.concurrent.duration.*

import surreal4s.*
import surreal4s.sql.*
import surreal4s.codec.{DecodingError, SurrealCodec}

object RuntimeLaws:
  final case class Rider(name: String, country: String) derives SurrealCodec
  final case class Machine(model: String, cc: Int) derives SurrealCodec
  final case class Rode(season: Int) derives SurrealCodec

  val riders   = Table[Rider]("rider")
  val machines = Table[Machine]("machine")
  val rode     = Edge[Rider, Rode, Machine]("rode")

  private def check(cond: Boolean, message: => String): Unit =
    if !cond
    then throw new AssertionError(message)

  def verifyEffectLaws[F[*]](run: [A] => F[A] => A)(using F: Effect[F]): Unit =
    val ran = new AtomicBoolean(false)
    val eff = F.delay(ran.set(true))
    check(!ran.get(), "Effect.delay must be lazy and not execute at construction time")
    run(eff)
    check(ran.get(), "Effect.delay must execute when run")

    val recovered = run(
      F.handleErrorWith(F.raiseError[Int](new IllegalStateException("boom"))) {
        case _: IllegalStateException => F.pure(42)
        case other                    => F.raiseError(other)
      }
    )
    check(recovered == 42, s"Expected 42 from handleErrorWith, got $recovered")

    val exitObserved = new AtomicReference[ExitCase](null)
    val ok           = run(F.guaranteeCase(F.pure(7))(ec => F.delay(exitObserved.set(ec))))
    check(ok == 7 && exitObserved.get() == ExitCase.Succeeded, "guaranteeCase must observe Succeeded")

    val primary   = new RuntimeException("primary")
    val secondary = new RuntimeException("finalizer")
    val caught    =
      try
        run(F.guaranteeCase(F.raiseError[Int](primary))(_ => F.raiseError(secondary)))
        null
      catch case e: Throwable => e
    check(caught eq primary, s"Primary error must not be masked by finalizer failure; got $caught")
    check(primary.getSuppressed.contains(secondary), "Finalizer failure must be attached as suppressed exception")

    val released   = new AtomicBoolean(false)
    val bracketVal = run(F.bracketCase(F.pure("res"))(r => F.pure(r.length))((_, _) => F.delay(released.set(true))))
    check(bracketVal == 3 && released.get(), "bracketCase must run release finalizer")

    val t0 = run(F.monotonic)
    run(F.sleep(15.millis))
    val t1 = run(F.monotonic)
    check(t1 >= t0, "monotonic clock must be non-decreasing")

    val raced = run(F.race(F.pure("fast"), F.flatMap(F.sleep(2.seconds))(_ => F.pure("slow"))))
    check(raced == Left("fast"), s"race should return faster side, got $raced")

    val fromFut = run(F.fromCompletableFuture(CompletableFuture.completedFuture("hello")))
    check(fromFut == "hello", s"fromCompletableFuture expected 'hello', got '$fromFut'")
  end verifyEffectLaws

  def verifyCrudAndGraph[F[*], S[*]](
      run: [A] => F[A] => A,
      collectStream: [A] => (S[A], Streamable[S, A]) => Vector[A],
  )(using
      F: Effect[F],
      S: StreamBridge[F, S],
      sm: Streamable[S, Record[Machine]],
  ): Unit =
    val transport = new ScriptedTransport()
    val observer  = new RecordingObserver[F]()
    val client    = transport.client[F, S](Some(observer))

    val crfObj = SurrealValue.obj(
      "id"    -> SurrealValue.RecordIdVal("machine", RecordKey.Str("crf450")),
      "model" -> SurrealValue.Str("CRF450R"),
      "cc"    -> SurrealValue.Int64(450L),
    )
    transport.onMethod("query") { req =>
      req.params.headOption match
        case Some(SurrealValue.Str(s)) if s.startsWith("CREATE ONLY")         =>
          Right(ScriptedTransport.okQueryResult(crfObj))
        case Some(SurrealValue.Str(s)) if s.startsWith("SELECT * FROM $p0->") =>
          Right(ScriptedTransport.okQueryResult(SurrealValue.arr(crfObj)))
        case _                                                                =>
          Right(ScriptedTransport.okQueryResult(SurrealValue.arr()))
    }

    val created = run(client.create(machines.id("crf450"), Machine("CRF450R", 450)))
    check(created == Record(machines.id("crf450"), Machine("CRF450R", 450)), s"Unexpected created record: $created")

    val traversed = run(client.select(riders.id("jett") -> rode -> machines).all)
    check(traversed == Vector(created), s"Unexpected traversed records: $traversed")

    val streamed = collectStream(client.select(riders.id("jett") -> rode -> machines).stream, sm)
    check(streamed == Vector(created), s"Unexpected streamed records: $streamed")

    check(observer.events.exists(_.isInstanceOf[ObserverEvent.RequestSent]), "Observer must record RequestSent")
    check(observer.events.exists(_.isInstanceOf[ObserverEvent.RequestSucceeded]), "Observer must record RequestSucceeded")
  end verifyCrudAndGraph

  def verifyReadValue[F[*], S[*]](
      run: [A] => F[A] => A
  )(using F: Effect[F], S: StreamBridge[F, S]): Unit =
    val transport = new ScriptedTransport()
    val client    = transport.client[F, S]()
    transport.enqueueMethod("query")(_ =>
      Right(ScriptedTransport.okQueryResult(SurrealValue.arr(SurrealValue.Int64(1L), SurrealValue.Int64(2L), SurrealValue.Int64(3L))))
    )
    transport.enqueueMethod("query")(_ => Right(ScriptedTransport.okQueryResult(SurrealValue.NoneVal)))

    val vec = run(client.query[Vector[Int]](sql"RETURN [1, 2, 3]").value)
    check(vec == Vector(1, 2, 3), s"Expected Vector(1, 2, 3), got $vec")

    val opt = run(client.query[Option[Int]](sql"RETURN NONE").value)
    check(opt.isEmpty, s"Expected None, got $opt")

  def verifyPagedStream[F[*], S[*]](
      collectStream: [A] => (S[A], Streamable[S, A]) => Vector[A]
  )(using
      F: Effect[F],
      S: StreamBridge[F, S],
      sm: Streamable[S, Record[Machine]],
  ): Unit =
    val transport = new ScriptedTransport()
    val client    = transport.client[F, S]()
    val page1     = Vector(
      SurrealValue.obj("id" -> SurrealValue.RecordIdVal("machine", RecordKey.Int64(1L)), "model" -> SurrealValue.Str("M1"), "cc" -> SurrealValue.Int64(250L)),
      SurrealValue.obj("id" -> SurrealValue.RecordIdVal("machine", RecordKey.Int64(2L)), "model" -> SurrealValue.Str("M2"), "cc" -> SurrealValue.Int64(450L)),
    )
    val page2     = Vector(
      SurrealValue.obj("id" -> SurrealValue.RecordIdVal("machine", RecordKey.Int64(3L)), "model" -> SurrealValue.Str("M3"), "cc" -> SurrealValue.Int64(500L))
    )
    transport.enqueueMethod("query")(_ => Right(ScriptedTransport.okQueryResult(SurrealValue.Arr(page1))))
    transport.enqueueMethod("query")(_ => Right(ScriptedTransport.okQueryResult(SurrealValue.Arr(page2))))

    val rows = collectStream(client.select(machines).pagedStream(pageSize = 2), sm)
    check(rows.map(_.value.model) == Vector("M1", "M2", "M3"), s"Unexpected pagedStream rows: $rows")
    check(transport.recordedRequests.count(_.method == "query") == 2, s"Expected 2 page RPCs, got ${transport.recordedRequests.size}")

  def verifyTransactionCommit[F[*], S[*]](
      run: [A] => F[A] => A
  )(using F: Effect[F], S: StreamBridge[F, S]): Unit =
    val transport = new ScriptedTransport()
    val client    = transport.client[F, S]()
    val txUuid    = UUID.randomUUID()

    transport.onMethod("begin")(_ => Right(SurrealValue.Uuid(txUuid)))
    transport.onMethod("commit")(_ => Right(SurrealValue.NoneVal))
    transport.onMethod("query")(_ => Right(ScriptedTransport.okQueryResult(SurrealValue.arr())))

    val ok = run(client.transaction() { tx =>
      F.map(tx.execute(sql"RETURN 1"))(_ => "committed")
    })
    check(ok == "committed", "Transaction must commit on success")
    check(transport.recordedRequests.exists(r => r.method == "query" && r.txId.contains(txUuid)), "Transaction query must carry txn UUID")
    check(transport.recordedRequests.exists(_.method == "commit"), "Transaction must send commit RPC")

  def verifyTransactionRollbackOnError[F[*], S[*]](
      run: [A] => F[A] => A
  )(using F: Effect[F], S: StreamBridge[F, S]): Unit =
    val transport = new ScriptedTransport()
    val client    = transport.client[F, S]()
    transport.onMethod("begin")(_ => Right(SurrealValue.Uuid(UUID.randomUUID())))
    transport.onMethod("cancel")(_ => Right(SurrealValue.NoneVal))

    val boom   = new IllegalStateException("body-failed")
    val thrown =
      try
        run(client.transaction() { _ =>
          F.raiseError[Unit](boom)
        })
        null
      catch case e: Throwable => e
    check(thrown eq boom, "Transaction must rethrow original body error")
    check(transport.recordedRequests.exists(_.method == "cancel"), "Transaction must send cancel RPC on body error")

  def verifyTransactionGenerationPinning[F[*], S[*]](
      run: [A] => F[A] => A
  )(using F: Effect[F], S: StreamBridge[F, S]): Unit =
    val transport = new ScriptedTransport()
    val client    = transport.client[F, S]()
    transport.onMethod("begin")(_ => Right(SurrealValue.Uuid(UUID.randomUUID())))
    transport.onMethod("cancel")(_ => Right(SurrealValue.NoneVal))
    transport.onMethod("query")(_ => Right(ScriptedTransport.okQueryResult(SurrealValue.arr())))

    val aborted =
      try
        run(client.transaction() { tx =>
          F.flatMap(F.delay(transport.simulateDisconnect()))(_ => tx.execute(sql"RETURN 1"))
        })
        null
      catch case e: Throwable => e
    check(aborted.isInstanceOf[SurrealError.TransactionAborted], s"Expected TransactionAborted after disconnect, got $aborted")

  def verifyTransactionOptInRetry[F[*], S[*]](
      run: [A] => F[A] => A
  )(using F: Effect[F], S: StreamBridge[F, S]): Unit =
    val transport   = new ScriptedTransport()
    val client      = transport.client[F, S]()
    val attempts    = new AtomicInteger(0)
    val conflictErr = SurrealError.TransactionConflict(
      ServerErrorDetails("Query", Some("TransactionConflict"), None, Some(-32009L), "conflict", None)
    )
    transport.onMethod("begin")(_ => Right(SurrealValue.Uuid(UUID.randomUUID())))
    transport.onMethod("commit") { _ =>
      if attempts.incrementAndGet() == 1
      then Left(conflictErr)
      else Right(SurrealValue.NoneVal)
    }
    val retried     = run(
      client.transaction(TransactionOptions.default.withRetryPolicy(RetryPolicy(maxRetries = 2, initialDelay = 1.millis))) { _ =>
        F.pure("ok-on-retry")
      }
    )
    check(retried == "ok-on-retry" && attempts.get() == 2, s"Expected opt-in retry to succeed on attempt 2, got $retried (attempts=${attempts.get()})")

  def verifySessions[F[*], S[*]](
      run: [A] => F[A] => A
  )(using F: Effect[F], S: StreamBridge[F, S]): Unit =
    val transport = new ScriptedTransport()
    val client    = transport.client[F, S]()
    transport.onMethod("attach")(_ => Right(SurrealValue.NoneVal))
    transport.onMethod("detach")(_ => Right(SurrealValue.NoneVal))
    transport.onMethod("use")(_ => Right(SurrealValue.obj()))
    transport.onMethod("set")(_ => Right(SurrealValue.NullVal))

    val res  = run(
      client.withSession() { session =>
        F.flatMap(session.use(Some("ns1"), Some("db1"))) { _ =>
          F.map(session.set("k", "v"))(_ => session.sessionId)
        }
      }
    )
    val reqs = transport.recordedRequests
    check(reqs.exists(r => r.method == "attach" && r.sessionId.contains(res)), "withSession must send attach")
    check(reqs.exists(r => r.method == "detach" && r.sessionId.contains(res)), "withSession must send detach")
    check(transport.activeSessions.isEmpty, "Session snapshot must be removed after detach")

  def verifyProvisionalStreamRows[F[*], S[*]](
      collectStream: [A] => (S[A], Streamable[S, A]) => Vector[A]
  )(using
      F: Effect[F],
      S: StreamBridge[F, S],
      sr: Streamable[S, Rider],
  ): Unit =
    val transport = new ScriptedTransport()
    val client    = transport.client[F, S]()
    val row1      = SurrealValue.obj("name" -> SurrealValue.Str("Jett"), "country" -> SurrealValue.Str("AU"))
    val row2      = SurrealValue.obj("name" -> SurrealValue.Str("Hunter"), "country" -> SurrealValue.Str("AU"))

    transport.onQueryStream { (_, _, sink) =>
      sink.offer(ScriptedStreamFrame.Begin(1, 1)): Unit
      sink.offer(ScriptedStreamFrame.Rows(0, SurrealValue.arr(row1, row2))): Unit
      sink.offer(ScriptedStreamFrame.Finished(0, "1ms", None, single = false, error = None)): Unit
      sink.offer(ScriptedStreamFrame.End(1, "1ms", error = None)): Unit
      sink.complete()
    }
    val okRows = collectStream(client.query[Rider](sql"SELECT * FROM $riders").provisionalStream, sr)
    check(okRows == Vector(Rider("Jett", "AU"), Rider("Hunter", "AU")), s"Unexpected provisionalStream rows: $okRows")

  def verifyProvisionalStreamMultiStatement[F[*], S[*]](
      collectStream: [A] => (S[A], Streamable[S, A]) => Vector[A]
  )(using
      F: Effect[F],
      S: StreamBridge[F, S],
      si: Streamable[S, Int],
  ): Unit =
    val transport = new ScriptedTransport()
    val client    = transport.client[F, S]()
    transport.onQueryStream { (_, _, sink) =>
      sink.offer(ScriptedStreamFrame.Begin(1, 3)): Unit
      sink.offer(ScriptedStreamFrame.Value(0, SurrealValue.Int64(1L))): Unit
      sink.offer(ScriptedStreamFrame.Finished(0, "1ms", None, single = true, error = None)): Unit
      sink.offer(ScriptedStreamFrame.Value(1, SurrealValue.Int64(2L))): Unit
      sink.offer(ScriptedStreamFrame.Finished(1, "1ms", None, single = true, error = None)): Unit
      sink.offer(ScriptedStreamFrame.Value(2, SurrealValue.Int64(3L))): Unit
      sink.offer(ScriptedStreamFrame.Finished(2, "1ms", None, single = true, error = None)): Unit
      sink.offer(ScriptedStreamFrame.End(3, "1ms", error = None)): Unit
      sink.complete()
    }
    val rows      = collectStream(client.query[Int](sql"RETURN 1; RETURN 2; RETURN 3").provisionalStream, si)
    check(rows == Vector(3), s"Expected only last statement Vector(3), got $rows")

  def verifyProvisionalStreamRetracted[F[*], S[*]](
      collectStream: [A] => (S[A], Streamable[S, A]) => Vector[A]
  )(using
      F: Effect[F],
      S: StreamBridge[F, S],
      sr: Streamable[S, Rider],
  ): Unit =
    val transport = new ScriptedTransport()
    val client    = transport.client[F, S]()
    val row1      = SurrealValue.obj("name" -> SurrealValue.Str("Jett"), "country" -> SurrealValue.Str("AU"))

    transport.onQueryStream { (_, _, sink) =>
      val srvErr = SurrealError.Thrown(ServerErrorDetails("Thrown", None, None, Some(-32006L), "retract_me", None))
      sink.offer(ScriptedStreamFrame.Begin(1, 1)): Unit
      sink.offer(ScriptedStreamFrame.Rows(0, SurrealValue.arr(row1))): Unit
      sink.offer(ScriptedStreamFrame.Finished(0, "1ms", None, single = false, error = Some(srvErr))): Unit
      sink.offer(ScriptedStreamFrame.End(1, "1ms", error = Some(srvErr))): Unit
      sink.complete()
    }
    val retractedErr =
      try
        collectStream(client.query[Rider](sql"SELECT * FROM $riders").provisionalStream, sr): Unit
        null
      catch case e: Throwable => e
    check(retractedErr.isInstanceOf[SurrealError.StreamRetracted], s"Expected StreamRetracted, got $retractedErr")
    check(retractedErr.asInstanceOf[SurrealError.StreamRetracted].emittedRows == 1L, "StreamRetracted must carry emittedRows=1")

  def verifyProvisionalStreamEarlyCancel[F[*], S[*]](
      takeStream: [A] => (S[A], Int, Streamable[S, A]) => Vector[A],
      takeNeedsExtraElement: Boolean = false,
  )(using
      F: Effect[F],
      S: StreamBridge[F, S],
      sr: Streamable[S, Rider],
  ): Unit =
    val transport = new ScriptedTransport()
    val client    = transport.client[F, S]()
    val row1      = SurrealValue.obj("name" -> SurrealValue.Str("Jett"), "country" -> SurrealValue.Str("AU"))
    val row2      = SurrealValue.obj("name" -> SurrealValue.Str("Hunter"), "country" -> SurrealValue.Str("AU"))

    transport.onQueryStream { (_, _, sink) =>
      sink.offer(ScriptedStreamFrame.Begin(1, 1)): Unit
      sink.offer(ScriptedStreamFrame.Rows(0, SurrealValue.arr(row1))): Unit
      if takeNeedsExtraElement
      then sink.offer(ScriptedStreamFrame.Rows(0, SurrealValue.arr(row2))): Unit
    }
    val taken = takeStream(client.query[Rider](sql"SELECT * FROM $riders").provisionalStream, 1, sr)
    check(taken == Vector(Rider("Jett", "AU")), s"Expected 1 row from take(1), got $taken")
    awaitCondition(1000L)(transport.cancelledStreamIds.nonEmpty)
    check(transport.cancelledStreamIds.nonEmpty, "Early stop on provisionalStream must invoke query_cancel")

  def verifyLivePreRegistrationAndKilled[F[*], S[*]](
      collectStream: [A] => (S[A], Streamable[S, A]) => Vector[A]
  )(using
      F: Effect[F],
      S: StreamBridge[F, S],
      sl: Streamable[S, LiveEvent[Machine]],
  ): Unit =
    val transport = new ScriptedTransport()
    val client    = transport.client[F, S]()
    val liveId    = UUID.randomUUID()
    val crfObj    = SurrealValue.obj(
      "id"    -> SurrealValue.RecordIdVal("machine", RecordKey.Str("crf450")),
      "model" -> SurrealValue.Str("CRF450R"),
      "cc"    -> SurrealValue.Int64(450L),
    )

    transport.pushLiveFrame(liveId, ScriptedTransport.liveNotification(liveId, "CREATE", Some(crfObj)))
    transport.pushLiveFrame(liveId, ScriptedTransport.liveNotification(liveId, "KILLED", None))
    transport.onMethod("live")(_ => Right(SurrealValue.Uuid(liveId)))
    transport.onMethod("kill")(_ => Right(SurrealValue.NoneVal))

    val events = collectStream(client.live(machines).stream, sl)
    check(
      events == Vector(
        LiveEvent.Created(Record(machines.id("crf450"), Machine("CRF450R", 450))),
        LiveEvent.Killed(liveId),
      ),
      s"Unexpected live events: $events",
    )
    check(!transport.recordedRequests.exists(_.method == "kill"), "KILLED stream must terminate cleanly without sending kill")

  def verifyLiveServerError[F[*], S[*]](
      collectStream: [A] => (S[A], Streamable[S, A]) => Vector[A]
  )(using
      F: Effect[F],
      S: StreamBridge[F, S],
      sl: Streamable[S, LiveEvent[Machine]],
  ): Unit =
    val transport = new ScriptedTransport()
    val client    = transport.client[F, S]()
    val errLiveId = UUID.randomUUID()
    transport.onMethod("live")(_ => Right(SurrealValue.Uuid(errLiveId)))
    transport.pushLiveFrame(
      errLiveId,
      ScriptedTransport.liveNotification(errLiveId, "ERROR", Some(SurrealValue.Str("permissions revoked"))),
    )
    val liveErr   =
      try
        collectStream(client.live(machines).stream, sl): Unit
        null
      catch case e: Throwable => e
    check(liveErr.isInstanceOf[SurrealError.LiveQueryFailed], s"Expected LiveQueryFailed on ERROR action, got $liveErr")

  def verifyLiveDecodeFailedContinues[F[*], S[*]](
      collectStream: [A] => (S[A], Streamable[S, A]) => Vector[A]
  )(using
      F: Effect[F],
      S: StreamBridge[F, S],
      sl: Streamable[S, LiveEvent[Machine]],
  ): Unit =
    val transport = new ScriptedTransport()
    val client    = transport.client[F, S]()
    val liveId    = UUID.randomUUID()
    val badObj    = SurrealValue.obj(
      "id"    -> SurrealValue.RecordIdVal("machine", RecordKey.Str("bad")),
      "model" -> SurrealValue.Int64(5L),
      "cc"    -> SurrealValue.Int64(450L),
    )
    val goodObj   = SurrealValue.obj(
      "id"    -> SurrealValue.RecordIdVal("machine", RecordKey.Str("good")),
      "model" -> SurrealValue.Str("YZ450F"),
      "cc"    -> SurrealValue.Int64(450L),
    )
    transport.onMethod("live")(_ => Right(SurrealValue.Uuid(liveId)))
    transport.pushLiveFrame(liveId, ScriptedTransport.liveNotification(liveId, "CREATE", Some(badObj)))
    transport.pushLiveFrame(liveId, ScriptedTransport.liveNotification(liveId, "CREATE", Some(goodObj)))
    transport.pushLiveFrame(liveId, ScriptedTransport.liveNotification(liveId, "KILLED", None))

    val events = collectStream(client.live(machines).stream, sl)
    check(events.size == 3, s"Expected 3 live events including DecodeFailed, got $events")
    events.head match
      case LiveEvent.DecodeFailed("CREATE", Some(rid), _: DecodingError.TypeMismatch) =>
        check(rid == machines.id("bad"), s"Unexpected recordId on DecodeFailed: $rid")
      case other                                                                      =>
        throw new AssertionError(s"Expected DecodeFailed for 'bad', got $other")
    check(events(1) == LiveEvent.Created(Record(machines.id("good"), Machine("YZ450F", 450))), s"Expected subsequent Created event, got ${events(1)}")
    check(events(2) == LiveEvent.Killed(liveId), s"Expected Killed event, got ${events(2)}")

  def verifyLiveEarlyStopSendsKill[F[*], S[*]](
      takeStream: [A] => (S[A], Int, Streamable[S, A]) => Vector[A],
      takeNeedsExtraElement: Boolean = false,
  )(using
      F: Effect[F],
      S: StreamBridge[F, S],
      sl: Streamable[S, LiveEvent[Machine]],
  ): Unit =
    val transport  = new ScriptedTransport()
    val client     = transport.client[F, S]()
    val stopLiveId = UUID.randomUUID()
    val crfObj     = SurrealValue.obj(
      "id"    -> SurrealValue.RecordIdVal("machine", RecordKey.Str("crf450")),
      "model" -> SurrealValue.Str("CRF450R"),
      "cc"    -> SurrealValue.Int64(450L),
    )
    transport.onMethod("live")(_ => Right(SurrealValue.Uuid(stopLiveId)))
    transport.onMethod("kill")(_ => Right(SurrealValue.NoneVal))
    transport.pushLiveFrame(stopLiveId, ScriptedTransport.liveNotification(stopLiveId, "CREATE", Some(crfObj)))
    if takeNeedsExtraElement
    then transport.pushLiveFrame(stopLiveId, ScriptedTransport.liveNotification(stopLiveId, "UPDATE", Some(crfObj)))
    val firstEvent = takeStream(client.live(machines).stream, 1, sl)
    check(firstEvent.size == 1, s"Expected 1 event from take(1), got $firstEvent")
    awaitCondition(1000L)(transport.recordedRequests.exists(_.method == "kill"))
    check(transport.recordedRequests.exists(_.method == "kill"), "Early stop on live stream must send kill RPC")

  private def awaitCondition(timeoutMillis: Long)(cond: => Boolean): Unit =
    val deadline = System.nanoTime() + timeoutMillis * 1_000_000L
    while !cond && System.nanoTime() < deadline do Thread.sleep(5L)
