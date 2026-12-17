package surreal4s.testkit

import java.util.{ArrayDeque, UUID}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import java.util.concurrent.{CompletableFuture, ConcurrentHashMap, ConcurrentLinkedQueue, CopyOnWriteArrayList}

import scala.concurrent.duration.*

import surreal4s.*
import surreal4s.internal.*
import surreal4s.codec.CborCodec

final case class RecordedRequest(
    method: String,
    params: Vector[SurrealValue] = Vector.empty,
    sessionId: Option[UUID] = None,
    txId: Option[UUID] = None,
    expectedGeneration: Option[Long] = None,
)

final case class RecordedSession(
    sessionId: UUID,
    namespace: Option[String] = None,
    database: Option[String] = None,
    auth: Auth = Auth.None,
    tokens: Option[Tokens] = None,
    variables: Map[String, SurrealValue] = Map.empty,
)

enum ScriptedStreamFrame:
  case Begin(version: Int, statements: Int)
  case Rows(index: Int, values: SurrealValue)
  case Value(index: Int, value: SurrealValue)
  case Finished(index: Int, time: String, stmtType: Option[String], single: Boolean, error: Option[SurrealError.ServerError])
  case End(results: Int, time: String, error: Option[SurrealError.ServerError])

final class ScriptedStreamSink private[testkit] (
    private val queue: BoundedAsyncQueue[QueryStreamFrame]
):
  def offer(frame: ScriptedStreamFrame): Boolean =
    queue.offer(ScriptedTransport.toInternalStreamFrame(frame))

  def complete(): Unit = queue.complete()

  def fail(error: Throwable): Unit = queue.fail(error)

enum ScriptedLiveFrame:
  case Notification(liveId: UUID, action: String, result: Option[SurrealValue], record: Option[SurrealValue] = None)
  case ResumedAfterGap(newLiveId: UUID, cause: Throwable)

final class ScriptedTransport(
    val settings: ClientSettings = ClientSettings.of("ws://localhost:8000/ns/test/db/test/rpc"),
    val serverVersion: ServerVersion = ServerVersion("surrealdb-4.0.2", 4, 0, 2),
):

  private val idGen                                                           = new AtomicLong(0L)
  private val genRef                                                          = new AtomicLong(1L)
  private val closedFlag                                                      = new AtomicBoolean(false)
  private val recorded                                                        = new CopyOnWriteArrayList[RecordedRequest]()
  private val handlers                                                        = new ConcurrentHashMap[String, RecordedRequest => CompletableFuture[CborSlice]]()
  private val queues                                                          = new ConcurrentHashMap[String, ArrayDeque[RecordedRequest => CompletableFuture[CborSlice]]]()
  private val liveRegs                                                        = new ConcurrentHashMap[UUID, LiveRegistration]()
  private val pendingLive                                                     = new ConcurrentHashMap[UUID, ArrayDeque[LiveFrame]]()
  private val sessions                                                        = new ConcurrentHashMap[UUID, SessionSnapshot]()
  private val streamQueues                                                    = new ConcurrentHashMap[Long, BoundedAsyncQueue[QueryStreamFrame]]()
  private val cancelledIds                                                    = new CopyOnWriteArrayList[Long]()
  private val pendingEvents                                                   = new ConcurrentLinkedQueue[ObserverEvent]()
  private var streamHook: (Long, RecordedRequest, ScriptedStreamSink) => Unit = (_, _, _) => ()

  def generation: Long = genRef.get()

  def isClosed: Boolean = closedFlag.get()

  def recordedRequests: Vector[RecordedRequest] =
    val bld = Vector.newBuilder[RecordedRequest]
    recorded.forEach(bld += _)
    bld.result()

  def cancelledStreamIds: Vector[Long] =
    val bld = Vector.newBuilder[Long]
    cancelledIds.forEach(bld += _)
    bld.result()

  def activeSessions: Vector[RecordedSession] =
    val bld = Vector.newBuilder[RecordedSession]
    sessions.values().forEach(s => bld += ScriptedTransport.toRecordedSession(s))
    bld.result()

  def onMethod(method: String)(handler: RecordedRequest => Either[Throwable, SurrealValue]): Unit =
    handlers.put(
      method,
      req =>
        handler(req) match
          case Left(err) => CompletableFuture.failedFuture(err)
          case Right(v)  => CompletableFuture.completedFuture(ScriptedTransport.sliceOf(v)),
    ): Unit

  def enqueueMethod(method: String)(handler: RecordedRequest => Either[Throwable, SurrealValue]): Unit =
    val q = queues.computeIfAbsent(method, _ => new ArrayDeque())
    q.synchronized {
      q.addLast(req =>
        handler(req) match
          case Left(err) => CompletableFuture.failedFuture(err)
          case Right(v)  => CompletableFuture.completedFuture(ScriptedTransport.sliceOf(v))
      )
    }

  def onQueryStream(hook: (Long, RecordedRequest, ScriptedStreamSink) => Unit): Unit =
    streamHook = hook

  def pushLiveFrame(liveId: UUID, frame: ScriptedLiveFrame): Unit =
    val internal = ScriptedTransport.toInternalLiveFrame(frame)
    val reg      = liveRegs.get(liveId)
    if reg != null then
      if !reg.queue.offer(internal) then liveRegs.remove(liveId, reg): Unit
      else
        internal match
          case LiveFrame.Notification(_, "KILLED" | "ERROR", _, _, _) =>
            liveRegs.remove(liveId, reg): Unit
            reg.queue.complete()
          case _                                                      => ()
    else
      val q = pendingLive.computeIfAbsent(liveId, _ => new ArrayDeque())
      q.synchronized(q.addLast(internal))

  def simulateDisconnect(newLiveIds: Map[UUID, UUID] = Map.empty, cause: Throwable = SurrealError.ConnectionFailed("Simulated drop")): Unit =
    val oldGen   = genRef.get()
    val newGen   = genRef.incrementAndGet()
    pendingEvents.offer(ObserverEvent.Disconnected(oldGen, Option(cause.getMessage).getOrElse(cause.getClass.getSimpleName))): Unit
    pendingEvents.offer(ObserverEvent.Reconnecting(1, 0.millis)): Unit
    streamQueues.forEach { (id, q) =>
      if streamQueues.remove(id, q)
      then q.fail(SurrealError.OutcomeUnknown("Connection lost during query_stream", cause))
    }
    val snapshot = Vector.newBuilder[(UUID, LiveRegistration)]
    liveRegs.forEach((id, reg) => snapshot += (id -> reg))
    snapshot.result().foreach { case (oldId, reg) =>
      val newId = newLiveIds.getOrElse(oldId, UUID.randomUUID())
      liveRegs.remove(oldId, reg): Unit
      liveRegs.put(newId, reg): Unit
      pendingEvents.offer(ObserverEvent.LiveGap(oldId, newId)): Unit
      reg.queue.offer(LiveFrame.ResumedAfterGap(newId, cause)): Unit
    }
    pendingEvents.offer(ObserverEvent.Connected(newGen, serverVersion.raw)): Unit

  private val internalTransport: Transport = new Transport:
    def settings: ClientSettings     = ScriptedTransport.this.settings
    def generation: Long             = genRef.get()
    def serverVersion: ServerVersion = ScriptedTransport.this.serverVersion
    def isClosed: Boolean            = closedFlag.get()

    def sendRpc(request: RpcRequest, timeout: FiniteDuration): CompletableFuture[CborSlice] =
      if closedFlag.get() then CompletableFuture.failedFuture(SurrealError.NotSent("Transport closed"))
      else
        request.expectedGeneration match
          case Some(expGen) if expGen != genRef.get() =>
            CompletableFuture.failedFuture(SurrealError.TransactionAborted(s"Generation mismatch: expected $expGen, current ${genRef.get()}"))
          case _                                      =>
            val rec     = ScriptedTransport.toRecordedRequest(request)
            recorded.add(rec): Unit
            val q       = queues.get(request.method)
            val nextOpt =
              if q != null
              then q.synchronized(Option(q.pollFirst()))
              else None
            nextOpt.orElse(Option(handlers.get(request.method))) match
              case Some(fn) => fn(rec)
              case None     => CompletableFuture.failedFuture(SurrealError.ProtocolViolation(s"No scripted handler for RPC '${request.method}'"))

    def openQueryStream(request: RpcRequest, bufferCapacity: Int): CompletableFuture[StreamHandle[QueryStreamFrame]] =
      if closedFlag.get() then CompletableFuture.failedFuture(SurrealError.NotSent("Transport closed"))
      else
        val rec       = ScriptedTransport.toRecordedRequest(request)
        recorded.add(rec): Unit
        val reqId     = idGen.incrementAndGet()
        val queue     = new BoundedAsyncQueue[QueryStreamFrame](bufferCapacity)
        streamQueues.put(reqId, queue): Unit
        val cancelled = new AtomicBoolean(false)
        val cancelFn  = () =>
          if cancelled.compareAndSet(false, true) then
            streamQueues.remove(reqId, queue): Unit
            cancelledIds.add(reqId): Unit
            queue.complete()
        streamHook(reqId, rec, new ScriptedStreamSink(queue))
        CompletableFuture.completedFuture(StreamHandle(reqId, genRef.get(), queue, cancelFn))

    def beginLiveOpen(): Unit = ()

    def endLiveOpen(): Unit = ()

    def registerLive(liveId: UUID, registration: LiveRegistration): Unit =
      liveRegs.put(liveId, registration): Unit
      val buffered = pendingLive.remove(liveId)
      if buffered != null then
        buffered.synchronized {
          while !buffered.isEmpty do
            val frame = buffered.removeFirst()
            if !registration.queue.offer(frame) then
              liveRegs.remove(liveId, registration): Unit
              buffered.clear()
            else
              frame match
                case LiveFrame.Notification(_, "KILLED" | "ERROR", _, _, _) =>
                  liveRegs.remove(liveId, registration): Unit
                  registration.queue.complete()
                  buffered.clear()
                case _                                                      => ()
        }

    def unregisterLive(liveId: UUID): Unit =
      liveRegs.remove(liveId): Unit
      pendingLive.remove(liveId): Unit

    def registerSession(snapshot: SessionSnapshot): Unit =
      sessions.put(snapshot.sessionId, snapshot): Unit

    def updateSession(sessionId: UUID)(f: SessionSnapshot => SessionSnapshot): Unit =
      sessions.computeIfPresent(sessionId, (_, s) => f(s)): Unit

    def unregisterSession(sessionId: UUID): Unit =
      sessions.remove(sessionId): Unit

    def close(): CompletableFuture[Unit] =
      closedFlag.set(true)
      liveRegs.values().forEach(_.queue.complete())
      liveRegs.clear()
      streamQueues.values().forEach(_.complete())
      streamQueues.clear()
      CompletableFuture.completedFuture(())

  def client[F[*], S[*]](observer: Option[Observer[F]] = None)(using F: Effect[F], S: StreamBridge[F, S]): SurrealClient[F, S] =
    val obs              = observer.getOrElse(Observer.noop[F])
    def drain(): F[Unit] =
      F.suspend {
        val next = pendingEvents.poll()
        if next == null then F.unit
        else F.flatMap(F.handleErrorWith(obs.onEvent(next))(_ => F.unit))(_ => drain())
      }
    SurrealClient.fromTransport[F, S](internalTransport, observer, drain)

object ScriptedTransport:
  private[testkit] def sliceOf(value: SurrealValue): CborSlice =
    val bytes = CborCodec.encodeValue(value)
    CborSlice(bytes, 0, bytes.length)

  private[testkit] def toRecordedRequest(req: RpcRequest): RecordedRequest =
    RecordedRequest(
      method = req.method,
      params = req.params.map(_.toSurrealValue),
      sessionId = req.sessionId,
      txId = req.txId,
      expectedGeneration = req.expectedGeneration,
    )

  private[testkit] def toRecordedSession(snap: SessionSnapshot): RecordedSession =
    RecordedSession(
      sessionId = snap.sessionId,
      namespace = snap.namespace,
      database = snap.database,
      auth = snap.auth,
      tokens = snap.tokens,
      variables = snap.variables.view.mapValues(_.toSurrealValue).toMap,
    )

  private[testkit] def toInternalStreamFrame(frame: ScriptedStreamFrame): QueryStreamFrame =
    frame match
      case ScriptedStreamFrame.Begin(v, s)                  => QueryStreamFrame.Begin(v, s)
      case ScriptedStreamFrame.Rows(idx, values)            => QueryStreamFrame.Rows(idx, sliceOf(values))
      case ScriptedStreamFrame.Value(idx, value)            => QueryStreamFrame.Value(idx, sliceOf(value))
      case ScriptedStreamFrame.Finished(i, t, st, sgl, err) => QueryStreamFrame.Finished(i, t, st, sgl, err)
      case ScriptedStreamFrame.End(res, t, err)             => QueryStreamFrame.End(res, t, err)

  private[testkit] def toInternalLiveFrame(frame: ScriptedLiveFrame): LiveFrame =
    frame match
      case ScriptedLiveFrame.ResumedAfterGap(id, cause)      =>
        LiveFrame.ResumedAfterGap(id, cause)
      case ScriptedLiveFrame.Notification(id, act, res, rec) =>
        LiveFrame.Notification(
          liveId = id,
          action = act,
          record = rec.map(sliceOf),
          result = res.map(sliceOf),
          raw = SurrealValue.obj(
            "id"     -> SurrealValue.Uuid(id),
            "action" -> SurrealValue.Str(act),
            "result" -> res.getOrElse(SurrealValue.NoneVal),
          ),
        )

  def okQueryResult(result: SurrealValue): SurrealValue =
    SurrealValue.arr(
      SurrealValue.obj(
        "status" -> SurrealValue.Str("OK"),
        "time"   -> SurrealValue.Str("100µs"),
        "result" -> result,
      )
    )

  def errQueryResult(kind: String, detailKind: Option[String], message: String): SurrealValue =
    val base        = Vector(
      "status" -> SurrealValue.Str("ERR"),
      "time"   -> SurrealValue.Str("100µs"),
      "kind"   -> SurrealValue.Str(kind),
      "result" -> SurrealValue.Str(message),
    )
    val withDetails = detailKind match
      case Some(dk) => base :+ ("details" -> SurrealValue.obj("kind" -> SurrealValue.Str(dk)))
      case None     => base
    SurrealValue.arr(SurrealValue.Obj(withDetails))

  def liveNotification(
      liveId: UUID,
      action: String,
      result: Option[SurrealValue],
      record: Option[SurrealValue] = None,
  ): ScriptedLiveFrame.Notification =
    ScriptedLiveFrame.Notification(liveId, action, result, record)
