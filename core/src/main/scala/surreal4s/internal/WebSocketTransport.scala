package surreal4s.internal

import java.time.Instant
import java.nio.ByteBuffer
import java.util.concurrent.*
import java.util.{ArrayDeque, Arrays, UUID}
import java.net.http.{HttpClient, WebSocket}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong, AtomicReference}

import scala.concurrent.duration.*

import surreal4s.*
import surreal4s.codec.{CborReader, CborWriter, FieldPath}

private[surreal4s] final class WebSocketTransport private (
    val settings: ClientSettings,
    authFetcher: Option[() => CompletableFuture[Auth]],
    eventSink: ObserverEvent => Unit,
    wsOpener: Option[WebSocket.Listener => CompletableFuture[WebSocket]],
) extends Transport:

  import WebSocketTransport.*

  private val scheduler: ScheduledExecutorService =
    Executors.newSingleThreadScheduledExecutor { runnable =>
      val t = new Thread(runnable, "surreal4s-transport-scheduler")
      t.setDaemon(true)
      t
    }

  private lazy val httpClient: HttpClient =
    val b = HttpClient.newBuilder().connectTimeout(java.time.Duration.ofMillis(settings.connectTimeout.toMillis))
    settings.sslContext.foreach(ctx => b.sslContext(ctx): Unit)
    b.build()

  private val closedFlag        = new AtomicBoolean(false)
  private val idGen             = new AtomicLong(0L)
  private val generationRef     = new AtomicLong(0L)
  private val serverVersionRef  = new AtomicReference[ServerVersion](ServerVersion("4.0.0", 4, 0, 0))
  private val currentConn       = new AtomicReference[ConnectionState](null)
  private val reconnectFuture   = new AtomicReference[CompletableFuture[ConnectionState]](null)
  private val inFlightLiveOpens = new AtomicInteger(0)

  private val sessions          = new ConcurrentHashMap[UUID, SessionSnapshot]()
  private val failedSessions    = new ConcurrentHashMap[UUID, Throwable]()
  private val sessionRenewTasks = new ConcurrentHashMap[UUID, ScheduledFuture[?]]()
  private val sessionRenewing   = new ConcurrentHashMap[UUID, AtomicBoolean]()
  private val sessionLastExpMs  = new ConcurrentHashMap[UUID, java.lang.Long]()
  private val liveById          = new ConcurrentHashMap[UUID, LiveRegistration]()
  private val pendingLive       = new ConcurrentHashMap[UUID, ArrayDeque[LiveFrame]]()
  private val rootTokensRef     = new AtomicReference[Option[Tokens]](None)
  private val rootLastExpMs     = new AtomicLong(0L)
  private val rootRenewing      = new AtomicBoolean(false)
  private val renewTaskRef      = new AtomicReference[ScheduledFuture[?]](null)
  private val pingTaskRef       = new AtomicReference[ScheduledFuture[?]](null)

  def generation: Long = generationRef.get()

  def serverVersion: ServerVersion = serverVersionRef.get()

  def isClosed: Boolean = closedFlag.get()

  private[surreal4s] def pendingLiveCount: Int = pendingLive.size()

  private[surreal4s] def isSchedulerShutdown: Boolean = scheduler.isShutdown

  def start(): CompletableFuture[WebSocketTransport] =
    connectAndHandshake(previousCause = None)
      .handle[Either[Throwable, WebSocketTransport]] { (conn, ex) =>
        if ex != null then
          if closedFlag.compareAndSet(false, true)
          then scheduler.shutdownNow(): Unit
          Left(unwrap(ex))
        else
          currentConn.set(conn)
          scheduleKeepalive()
          Right(this)
      }
      .thenCompose {
        case Left(err)        => CompletableFuture.failedFuture[WebSocketTransport](err)
        case Right(transport) => CompletableFuture.completedFuture(transport)
      }

  def sendRpc(request: RpcRequest, timeout: FiniteDuration): CompletableFuture[CborSlice] =
    if closedFlag.get() then CompletableFuture.failedFuture(SurrealError.NotSent("Client is closed"))
    else
      checkSessionFailure(request) match
        case Some(err) => CompletableFuture.failedFuture(err)
        case None      =>
          val conn = currentConn.get()
          if conn == null || conn.closed.get() then
            request.expectedGeneration match
              case Some(expGen) =>
                CompletableFuture.failedFuture(
                  SurrealError.TransactionAborted(s"Connection generation $expGen was lost")
                )
              case None         =>
                val rf = reconnectFuture.get()
                if rf != null then
                  val result      = new CompletableFuture[CborSlice]()
                  val timeoutTask = scheduler.schedule(
                    (() => result.completeExceptionally(SurrealError.NotSent("Timed out waiting for reconnect")): Unit): Runnable,
                    timeout.toMillis,
                    TimeUnit.MILLISECONDS,
                  )
                  rf.whenComplete { (newConn, ex) =>
                    timeoutTask.cancel(false): Unit
                    if ex != null then result.completeExceptionally(SurrealError.NotSent("Reconnect failed before send", unwrap(ex))): Unit
                    else
                      checkSessionFailure(request) match
                        case Some(sessErr) => result.completeExceptionally(sessErr): Unit
                        case None          =>
                          sendOnConnection(newConn, request, timeout).whenComplete { (slice, err) =>
                            if err != null
                            then result.completeExceptionally(unwrap(err)): Unit
                            else result.complete(slice): Unit
                          }: Unit
                  }: Unit
                  result
                else CompletableFuture.failedFuture(SurrealError.NotSent("Connection is not active"))
          else
            request.expectedGeneration match
              case Some(expGen) if conn.generation != expGen =>
                CompletableFuture.failedFuture(
                  SurrealError.TransactionAborted(s"Transaction pinned to generation $expGen, active generation is ${conn.generation}")
                )
              case _                                         =>
                sendOnConnection(conn, request, timeout)
  end sendRpc

  def openQueryStream(
      request: RpcRequest,
      bufferCapacity: Int,
  ): CompletableFuture[StreamHandle[QueryStreamFrame]] =
    if closedFlag.get() then CompletableFuture.failedFuture(SurrealError.NotSent("Client is closed"))
    else
      checkSessionFailure(request) match
        case Some(err) => CompletableFuture.failedFuture(err)
        case None      =>
          val conn = currentConn.get()
          if conn == null || conn.closed.get() then
            request.expectedGeneration match
              case Some(expGen) =>
                CompletableFuture.failedFuture(SurrealError.TransactionAborted(s"Connection generation $expGen was lost"))
              case None         =>
                CompletableFuture.failedFuture(SurrealError.NotSent("Connection is not active"))
          else
            request.expectedGeneration match
              case Some(expGen) if conn.generation != expGen =>
                CompletableFuture.failedFuture(
                  SurrealError.TransactionAborted(s"Transaction pinned to generation $expGen, active generation is ${conn.generation}")
                )
              case _                                         =>
                val reqId      = idGen.incrementAndGet()
                val bytes      =
                  try encodeRequest(reqId, request)
                  catch case e: Throwable => return CompletableFuture.failedFuture(SurrealError.NotSent("Failed to encode request", e))
                if bytes.length > settings.maxMessageBytes then
                  return CompletableFuture.failedFuture(
                    SurrealError.NotSent(s"Encoded request (${bytes.length} bytes) exceeded maxMessageBytes (${settings.maxMessageBytes})")
                  )
                val queue      = new BoundedAsyncQueue[QueryStreamFrame](bufferCapacity)
                val entry      = new ActiveQueryStream(reqId, queue, request.sessionId)
                val cancelled  = new AtomicBoolean(false)
                val cancelFn   = () =>
                  if cancelled.compareAndSet(false, true) then
                    conn.streams.remove(reqId): Unit
                    queue.complete()
                    if !conn.closed.get() && !closedFlag.get() then
                      val cancelReq = RpcRequest("query_cancel", Vector(RpcParam.value(SurrealValue.Int64(reqId))), request.sessionId)
                      sendOnConnection(conn, cancelReq, 5.seconds).whenComplete((_, _) => ()): Unit
                conn.streams.put(reqId, entry): Unit
                val writeState = new AtomicInteger(StateQueued)
                enqueueWrite(
                  conn,
                  new OutboundItem(
                    bytes = bytes,
                    state = writeState,
                    onWriteFailed = err =>
                      conn.streams.remove(reqId): Unit
                      queue.fail(err),
                  ),
                )
                CompletableFuture.completedFuture(StreamHandle(reqId, conn.generation, queue, cancelFn))
  end openQueryStream

  def beginLiveOpen(): Unit =
    inFlightLiveOpens.incrementAndGet(): Unit

  def endLiveOpen(): Unit =
    if inFlightLiveOpens.decrementAndGet() <= 0 then
      inFlightLiveOpens.set(0)
      pendingLive.clear()

  def registerLive(liveId: UUID, registration: LiveRegistration): Unit =
    liveById.put(liveId, registration): Unit
    val buffered = pendingLive.remove(liveId)
    if buffered != null then
      buffered.synchronized {
        while !buffered.isEmpty do
          val frame = buffered.removeFirst()
          if !registration.queue.offer(frame) then
            sendBestEffortKill(liveId, registration.sessionId)
            liveById.remove(liveId): Unit
            buffered.clear()
          else
            frame match
              case LiveFrame.Notification(_, "KILLED" | "ERROR", _, _, _) =>
                liveById.remove(liveId): Unit
                registration.queue.complete()
                buffered.clear()
              case _                                                      => ()
      }

  def unregisterLive(liveId: UUID): Unit =
    liveById.remove(liveId): Unit
    pendingLive.remove(liveId): Unit

  def registerSession(snapshot: SessionSnapshot): Unit =
    sessions.put(snapshot.sessionId, snapshot): Unit
    failedSessions.remove(snapshot.sessionId): Unit

  def updateSession(sessionId: UUID)(f: SessionSnapshot => SessionSnapshot): Unit =
    val updated = sessions.computeIfPresent(sessionId, (_, current) => f(current))
    if updated != null then
      updated.tokens match
        case Some(toks) if isSessionRenewable(updated.auth, toks) =>
          scheduleSessionRenewal(sessionId, toks)
        case _                                                    =>
          cancelSessionRenewal(sessionId)

  def unregisterSession(sessionId: UUID): Unit =
    sessions.remove(sessionId): Unit
    failedSessions.remove(sessionId): Unit
    cancelSessionRenewal(sessionId)
    sessionRenewing.remove(sessionId): Unit
    sessionLastExpMs.remove(sessionId): Unit

  def close(): CompletableFuture[Unit] =
    if !closedFlag.compareAndSet(false, true) then CompletableFuture.completedFuture(())
    else
      Option(pingTaskRef.getAndSet(null)).foreach(_.cancel(false): Unit)
      Option(renewTaskRef.getAndSet(null)).foreach(_.cancel(false): Unit)
      sessionRenewTasks.values().forEach(_.cancel(false): Unit)
      sessionRenewTasks.clear()
      sessionRenewing.clear()
      sessionLastExpMs.clear()
      val conn  = currentConn.getAndSet(null)
      val cause = SurrealError.NotSent("Client closed")
      if conn != null then failConnection(conn, cause, sendCloseFrame = true)
      val rf    = reconnectFuture.getAndSet(null)
      if rf != null then rf.completeExceptionally(cause): Unit
      liveById.values().forEach(_.queue.complete())
      liveById.clear()
      pendingLive.clear()
      sessions.clear()
      failedSessions.clear()
      scheduler.shutdownNow(): Unit
      CompletableFuture.completedFuture(())

  private def checkSessionFailure(request: RpcRequest): Option[Throwable] =
    if request.method == "detach" then None
    else request.sessionId.flatMap(sid => Option(failedSessions.get(sid)))

  private def sendOnConnection(
      conn: ConnectionState,
      request: RpcRequest,
      timeout: FiniteDuration,
  ): CompletableFuture[CborSlice] =
    val reqId = idGen.incrementAndGet()
    val bytes =
      try encodeRequest(reqId, request)
      catch case e: Throwable => return CompletableFuture.failedFuture(SurrealError.NotSent("Failed to encode request", e))
    if bytes.length > settings.maxMessageBytes then
      return CompletableFuture.failedFuture(
        SurrealError.NotSent(s"Encoded request (${bytes.length} bytes) exceeded maxMessageBytes (${settings.maxMessageBytes})")
      )

    val promise    = new CompletableFuture[CborSlice]()
    val writeState = new AtomicInteger(StateQueued)
    val pending    = new PendingRpc(reqId, promise, writeState)
    val item       = new OutboundItem(
      bytes = bytes,
      state = writeState,
      onWriteFailed = err =>
        conn.inFlight.remove(reqId): Unit
        promise.completeExceptionally(err): Unit,
    )
    conn.inFlight.put(reqId, pending): Unit

    val timeoutFuture = scheduler.schedule(
      (() => {
        val removed = conn.inFlight.remove(reqId)
        if removed != null then
          val st = writeState.getAndSet(StateDone)
          if st == StateQueued then
            conn.writeLock.synchronized {
              conn.writeQueue.remove(item): Unit
            }
            promise.completeExceptionally(SurrealError.NotSent(s"Request timed out before write after $timeout")): Unit
          else promise.completeExceptionally(SurrealError.RequestTimedOut(request.method, timeout)): Unit
      }): Runnable,
      timeout.toMillis,
      TimeUnit.MILLISECONDS,
    )
    promise.whenComplete { (_, _) =>
      timeoutFuture.cancel(false): Unit
      conn.inFlight.remove(reqId): Unit
    }: Unit

    enqueueWrite(conn, item)
    promise
  end sendOnConnection

  private def enqueueWrite(conn: ConnectionState, item: OutboundItem): Unit =
    var shouldDrain = false
    var alreadyDown = false
    conn.writeLock.synchronized {
      if conn.closed.get() then alreadyDown = true
      else if item.state.get() == StateQueued then
        conn.writeQueue.addLast(item)
        if !conn.writing then
          conn.writing = true
          shouldDrain = true
    }
    if alreadyDown then
      if item.state.compareAndSet(StateQueued, StateDone)
      then item.onWriteFailed(SurrealError.NotSent("Connection closed before request was written"))
    else if shouldDrain then drainWrites(conn)

  private def drainWrites(conn: ConnectionState): Unit =
    var continueLoop = true
    while continueLoop do
      var next: OutboundItem = null
      conn.writeLock.synchronized {
        while next == null && !conn.closed.get() && !conn.writeQueue.isEmpty do
          val cand = conn.writeQueue.removeFirst()
          if cand.state.compareAndSet(StateQueued, StateWriting)
          then next = cand
        if next == null
        then conn.writing = false
      }
      if next == null then continueLoop = false
      else
        val item      = next
        val sendFut   =
          try conn.ws.sendBinary(ByteBuffer.wrap(item.bytes), true)
          catch case e: Throwable => CompletableFuture.failedFuture[WebSocket](e)
        val handoff   = new AtomicReference[AnyRef](null)
        sendFut.whenComplete { (_, ex) =>
          val outcome: AnyRef = if ex != null then unwrap(ex) else SyncWriteOk
          if handoff.compareAndSet(null, outcome) then ()
          else onWriteCompleteAsync(conn, item, ex)
        }: Unit
        val immediate = handoff.getAndSet(SyncAsyncHandoff)
        if immediate == null then continueLoop = false
        else if immediate eq SyncWriteOk then item.state.compareAndSet(StateWriting, StateInFlight): Unit
        else
          val u = immediate.asInstanceOf[Throwable]
          if item.state.getAndSet(StateDone) != StateDone
          then item.onWriteFailed(SurrealError.OutcomeUnknown("WebSocket send failed", u))
          handleConnectionLoss(conn, u)
          continueLoop = false
  end drainWrites

  private def onWriteCompleteAsync(conn: ConnectionState, item: OutboundItem, ex: Throwable): Unit =
    if ex != null then
      val u = unwrap(ex)
      if item.state.getAndSet(StateDone) != StateDone
      then item.onWriteFailed(SurrealError.OutcomeUnknown("WebSocket send failed", u))
      handleConnectionLoss(conn, u)
    else
      item.state.compareAndSet(StateWriting, StateInFlight): Unit
      drainWrites(conn)

  private def connectAndHandshake(
      previousCause: Option[Throwable],
  ): CompletableFuture[ConnectionState] =
    val gen      = generationRef.incrementAndGet()
    val listener = new FrameListener()
    val wsFuture =
      wsOpener match
        case Some(open) => open(listener)
        case None       =>
          val builder = httpClient
            .newWebSocketBuilder()
            .connectTimeout(java.time.Duration.ofMillis(settings.connectTimeout.toMillis))
            .subprotocols("cbor.2")
          settings.headers.foreach { case (k, v) =>
            builder.header(k, v): Unit
          }
          builder.buildAsync(settings.endpoint, listener)

    wsFuture
      .handle[Either[SurrealError, ConnectionState]] { (ws, ex) =>
        if ex != null
        then Left(SurrealError.ConnectionFailed("WebSocket upgrade failed", unwrap(ex)))
        else
          val sub = Option(ws.getSubprotocol).getOrElse("")
          if sub != "cbor.2" then
            try ws.abort()
            catch case _: Throwable => ()
            Left(SurrealError.UnsupportedSubprotocol(sub))
          else
            val conn = new ConnectionState(gen, ws)
            listener.attach(conn)
            Right(conn)
      }
      .thenCompose {
        case Left(err)   => CompletableFuture.failedFuture[ConnectionState](err)
        case Right(conn) =>
          runHandshake(conn, isReconnect = previousCause.isDefined, cause = previousCause).handle { (ok, ex) =>
            if ex != null then
              failConnection(conn, unwrap(ex), sendCloseFrame = false)
              Left(unwrap(ex))
            else Right(ok)
          }.thenCompose {
            case Left(err) => CompletableFuture.failedFuture[ConnectionState](err)
            case Right(c)  => CompletableFuture.completedFuture(c)
          }
      }
  end connectAndHandshake

  private def runHandshake(
      conn: ConnectionState,
      isReconnect: Boolean,
      cause: Option[Throwable],
  ): CompletableFuture[ConnectionState] =
    sendOnConnection(conn, RpcRequest("version"), settings.connectTimeout).thenCompose { slice =>
      val reader = new CborReader(slice.bytes, slice.end, true)
      reader.seek(slice.start)
      reader.readString(FieldPath.Root) match
        case Left(err)     => CompletableFuture.failedFuture[ConnectionState](SurrealError.DecodingFailed(err))
        case Right(rawVer) =>
          ServerVersion.parse(rawVer) match
            case Left(unsupported) => CompletableFuture.failedFuture[ConnectionState](unsupported)
            case Right(ver)        =>
              serverVersionRef.set(ver)
              applyRootUse(conn)
                .thenCompose(_ => applyRootAuth(conn, isReconnect))
                .thenCompose(_ => applyInitialVars(conn))
                .thenCompose(_ => if isReconnect then restoreSessions(conn) else CompletableFuture.completedFuture(()))
                .thenCompose(_ =>
                  if isReconnect then restoreLiveQueries(conn, cause.getOrElse(SurrealError.ConnectionFailed("Reconnected"))) else CompletableFuture.completedFuture(())
                )
                .thenApply { _ =>
                  emitEvent(ObserverEvent.Connected(conn.generation, ver.raw))
                  conn
                }
    }

  private def applyRootUse(conn: ConnectionState): CompletableFuture[Unit] =
    if settings.isUrlScoped then CompletableFuture.completedFuture(())
    else if settings.namespace.isDefined || settings.database.isDefined then
      val nsVal = settings.namespace.map(SurrealValue.Str(_)).getOrElse(SurrealValue.NoneVal)
      val dbVal = settings.database.map(SurrealValue.Str(_)).getOrElse(SurrealValue.NoneVal)
      sendOnConnection(conn, RpcRequest("use", RpcParam.fromValues(Vector(nsVal, dbVal))), settings.connectTimeout).thenApply(_ => ())
    else CompletableFuture.completedFuture(())

  private def applyRootAuth(conn: ConnectionState, isReconnect: Boolean): CompletableFuture[Unit] =
    val cached = rootTokensRef.get()
    if isReconnect && cached.isDefined then
      val toks       = cached.get
      val expOpt     = JwtExpiry.extractExpiry(toks.access)
      val stillValid = expOpt.forall(_.isAfter(Instant.now().plusMillis(settings.expiryMargin.toMillis)))
      if stillValid then
        sendOnConnection(conn, RpcRequest("authenticate", Vector(RpcParam.value(SurrealValue.Str(toks.access)))), settings.connectTimeout).handle { (_, ex) =>
          if ex == null then Right(()) else Left(unwrap(ex))
        }.thenCompose {
          case Right(_) => CompletableFuture.completedFuture(())
          case Left(_)  => refreshOrFullAuth(conn, toks)
        }
      else refreshOrFullAuth(conn, toks)
    else resolveAndAuthenticate(conn, None)

  private def refreshOrFullAuth(conn: ConnectionState, current: Tokens): CompletableFuture[Unit] =
    current.refresh match
      case Some(refreshTok) =>
        val param = SurrealValue.obj("access" -> SurrealValue.Str(current.access), "refresh" -> SurrealValue.Str(refreshTok))
        sendOnConnection(conn, RpcRequest("refresh", Vector(RpcParam.value(param))), settings.connectTimeout).handle { (slice, ex) =>
          if ex == null then Right(slice) else Left(unwrap(ex))
        }.thenCompose {
          case Right(slice) =>
            parseTokensSlice(slice) match
              case Right(newToks) =>
                rootTokensRef.set(Some(newToks))
                scheduleRootRenewal(newToks)
                emitEvent(ObserverEvent.TokenRefreshed(None))
                CompletableFuture.completedFuture(())
              case Left(_)        =>
                resolveAndAuthenticate(conn, None)
          case Left(_)      =>
            resolveAndAuthenticate(conn, None)
        }
      case None             =>
        resolveAndAuthenticate(conn, None)

  private def resolveAndAuthenticate(conn: ConnectionState, sessionId: Option[UUID]): CompletableFuture[Unit] =
    val authFut: CompletableFuture[Auth] =
      if sessionId.isEmpty then
        authFetcher match
          case Some(fetch) => fetch()
          case None        => CompletableFuture.completedFuture(settings.auth)
      else CompletableFuture.completedFuture(Auth.None)
    authFut.thenCompose(auth => authenticateWith(conn, auth, sessionId, storeRootTokens = sessionId.isEmpty))

  private def authenticateWith(
      conn: ConnectionState,
      auth: Auth,
      sessionId: Option[UUID],
      storeRootTokens: Boolean,
  ): CompletableFuture[Unit] =
    authenticateReturningTokens(conn, auth, sessionId, storeRootTokens).thenApply(_ => ())

  private def authenticateReturningTokens(
      conn: ConnectionState,
      auth: Auth,
      sessionId: Option[UUID],
      storeRootTokens: Boolean,
  ): CompletableFuture[Option[Tokens]] =
    auth match
      case Auth.None       =>
        CompletableFuture.completedFuture(None)
      case Auth.Token(tok) =>
        sendOnConnection(conn, RpcRequest("authenticate", Vector(RpcParam.value(SurrealValue.Str(tok))), sessionId), settings.connectTimeout).thenApply { _ =>
          val toks = Tokens(tok, None)
          if storeRootTokens then
            rootTokensRef.set(Some(toks))
            if authFetcher.isDefined
            then scheduleRootRenewal(toks)
          Some(toks)
        }
      case other           =>
        val param = authToSurrealValue(other)
        sendOnConnection(conn, RpcRequest("signin", Vector(RpcParam.value(param)), sessionId), settings.connectTimeout).thenCompose { slice =>
          parseTokensSlice(slice) match
            case Right(toks) =>
              if storeRootTokens then
                rootTokensRef.set(Some(toks))
                scheduleRootRenewal(toks)
              CompletableFuture.completedFuture(Some(toks))
            case Left(err)   =>
              CompletableFuture.failedFuture(err)
        }

  private def applyInitialVars(conn: ConnectionState): CompletableFuture[Unit] =
    settings.initialVariables.foldLeft(CompletableFuture.completedFuture(())) { case (acc, (k, v)) =>
      acc.thenCompose(_ => sendOnConnection(conn, RpcRequest("set", RpcParam.fromValues(Vector(SurrealValue.Str(k), v))), settings.connectTimeout).thenApply(_ => ()))
    }

  private def restoreSessions(conn: ConnectionState): CompletableFuture[Unit] =
    val snaps = Vector.newBuilder[SessionSnapshot]
    sessions.values().forEach(snaps += _)
    snaps.result().foldLeft(CompletableFuture.completedFuture(())) { (acc, snap) =>
      acc.thenCompose { _ =>
        restoreSingleSession(conn, snap).handle { (_, ex) =>
          if ex != null then
            val cause = unwrap(ex)
            failedSessions.put(snap.sessionId, cause): Unit
            cancelSessionRenewal(snap.sessionId)
            sendBestEffortDetach(conn, snap.sessionId)
          else failedSessions.remove(snap.sessionId): Unit
        }
      }
    }
  end restoreSessions

  private def restoreSingleSession(conn: ConnectionState, snap: SessionSnapshot): CompletableFuture[Unit] =
    sendOnConnection(conn, RpcRequest("attach", Vector.empty, Some(snap.sessionId)), settings.connectTimeout).thenCompose { _ =>
      if snap.namespace.isDefined || snap.database.isDefined then
        val ns = snap.namespace.map(SurrealValue.Str(_)).getOrElse(SurrealValue.NoneVal)
        val db = snap.database.map(SurrealValue.Str(_)).getOrElse(SurrealValue.NoneVal)
        sendOnConnection(conn, RpcRequest("use", RpcParam.fromValues(Vector(ns, db)), Some(snap.sessionId)), settings.connectTimeout).thenApply(_ => ())
      else CompletableFuture.completedFuture(())
    }.thenCompose { _ =>
      restoreSessionAuth(conn, snap)
    }.thenCompose { _ =>
      snap.variables.foldLeft(CompletableFuture.completedFuture(())) { case (va, (k, v)) =>
        va.thenCompose(_ =>
          sendOnConnection(conn, RpcRequest("set", Vector(RpcParam.value(SurrealValue.Str(k)), v), Some(snap.sessionId)), settings.connectTimeout).thenApply(_ => ())
        )
      }
    }

  private def restoreSessionAuth(conn: ConnectionState, snap: SessionSnapshot): CompletableFuture[Unit] =
    snap.tokens match
      case Some(toks) =>
        sendOnConnection(conn, RpcRequest("authenticate", Vector(RpcParam.value(SurrealValue.Str(toks.access))), Some(snap.sessionId)), settings.connectTimeout)
          .handle[Either[Throwable, Unit]]((_, ex) => if ex == null then Right(()) else Left(unwrap(ex)))
          .thenCompose {
            case Right(_)  =>
              if isSessionRenewable(snap.auth, toks)
              then scheduleSessionRenewal(snap.sessionId, toks)
              CompletableFuture.completedFuture(())
            case Left(err) =>
              refreshOrReauthSession(conn, snap, toks, err)
          }
      case None       =>
        authenticateReturningTokens(conn, snap.auth, Some(snap.sessionId), storeRootTokens = false).thenApply { newToksOpt =>
          newToksOpt.foreach { newToks =>
            sessions.computeIfPresent(snap.sessionId, (_, cur) => cur.copy(tokens = Some(newToks))): Unit
            if isSessionRenewable(snap.auth, newToks)
            then scheduleSessionRenewal(snap.sessionId, newToks)
          }
        }

  private def refreshOrReauthSession(
      conn: ConnectionState,
      snap: SessionSnapshot,
      current: Tokens,
      priorError: Throwable,
  ): CompletableFuture[Unit] =
    current.refresh match
      case Some(refreshTok) =>
        val param = SurrealValue.obj("access" -> SurrealValue.Str(current.access), "refresh" -> SurrealValue.Str(refreshTok))
        sendOnConnection(conn, RpcRequest("refresh", Vector(RpcParam.value(param)), Some(snap.sessionId)), settings.connectTimeout)
          .handle[Either[Throwable, CborSlice]]((slice, ex) => if ex == null then Right(slice) else Left(unwrap(ex)))
          .thenCompose {
            case Right(slice) =>
              parseTokensSlice(slice) match
                case Right(newToks) =>
                  sessions.computeIfPresent(snap.sessionId, (_, cur) => cur.copy(tokens = Some(newToks))): Unit
                  if isSessionRenewable(snap.auth, newToks)
                  then scheduleSessionRenewal(snap.sessionId, newToks)
                  emitEvent(ObserverEvent.TokenRefreshed(Some(snap.sessionId)))
                  CompletableFuture.completedFuture(())
                case Left(_)        =>
                  reauthSessionFallback(conn, snap, priorError)
            case Left(_)      =>
              reauthSessionFallback(conn, snap, priorError)
          }
      case None             =>
        reauthSessionFallback(conn, snap, priorError)

  private def reauthSessionFallback(
      conn: ConnectionState,
      snap: SessionSnapshot,
      priorError: Throwable,
  ): CompletableFuture[Unit] =
    snap.auth match
      case Auth.None | Auth.Token(_) =>
        CompletableFuture.failedFuture(priorError)
      case renewable                 =>
        authenticateReturningTokens(conn, renewable, Some(snap.sessionId), storeRootTokens = false).thenApply { newToksOpt =>
          newToksOpt.foreach { newToks =>
            sessions.computeIfPresent(snap.sessionId, (_, cur) => cur.copy(tokens = Some(newToks))): Unit
            if isSessionRenewable(renewable, newToks)
            then scheduleSessionRenewal(snap.sessionId, newToks)
            emitEvent(ObserverEvent.TokenRefreshed(Some(snap.sessionId)))
          }
        }

  private def sendBestEffortDetach(conn: ConnectionState, sessionId: UUID): Unit =
    if !conn.closed.get() && !closedFlag.get() then
      sendOnConnection(conn, RpcRequest("detach", Vector.empty, Some(sessionId)), 5.seconds).whenComplete((_, _) => ()): Unit

  private def restoreLiveQueries(conn: ConnectionState, cause: Throwable): CompletableFuture[Unit] =
    val entries  = Vector.newBuilder[(UUID, LiveRegistration)]
    liveById.forEach((id, reg) => entries += (id -> reg))
    val snapshot = entries.result()
    if snapshot.isEmpty then CompletableFuture.completedFuture(())
    else
      beginLiveOpen()
      val chain = snapshot.foldLeft(CompletableFuture.completedFuture(())) { case (acc, (oldId, reg)) =>
        acc.thenCompose { _ =>
          if reg.queue.isClosed then
            liveById.remove(oldId, reg): Unit
            CompletableFuture.completedFuture(())
          else
            reg.sessionId.flatMap(sid => Option(failedSessions.get(sid))) match
              case Some(sessErr) =>
                liveById.remove(oldId, reg): Unit
                reg.queue.fail(sessErr)
                CompletableFuture.completedFuture(())
              case None          =>
                sendOnConnection(conn, reg.subscribeRequest, settings.connectTimeout).handle { (slice, ex) =>
                  if ex != null then
                    liveById.remove(oldId, reg): Unit
                    reg.queue.fail(unwrap(ex))
                  else
                    reg.extractLiveId(slice) match
                      case Left(err)    =>
                        liveById.remove(oldId, reg): Unit
                        reg.queue.fail(err)
                      case Right(newId) =>
                        liveById.remove(oldId, reg): Unit
                        liveById.put(newId, reg): Unit
                        emitEvent(ObserverEvent.LiveGap(oldId, newId))
                        if !reg.queue.offer(LiveFrame.ResumedAfterGap(newId, cause)) then
                          liveById.remove(newId, reg): Unit
                          sendBestEffortKill(newId, reg.sessionId)
                        else
                          val buffered = pendingLive.remove(newId)
                          if buffered != null then
                            buffered.synchronized {
                              while !buffered.isEmpty do
                                val frame = buffered.removeFirst()
                                if !reg.queue.offer(frame) then
                                  liveById.remove(newId, reg): Unit
                                  sendBestEffortKill(newId, reg.sessionId)
                                  buffered.clear()
                            }
                }
        }
      }
      chain.whenComplete((_, _) => endLiveOpen())
  end restoreLiveQueries

  private def isSessionRenewable(auth: Auth, tokens: Tokens): Boolean =
    tokens.refresh.isDefined || (auth match
      case Auth.None | Auth.Token(_) => false
      case _                         => true)

  private def computeRenewalDelayMs(exp: Instant, nowMs: Long, prevExpMs: Long): Option[Long] =
    val expMs       = exp.toEpochMilli
    val remainingMs = expMs - nowMs
    if remainingMs <= 0L then None
    else if prevExpMs > 0L && expMs <= prevExpMs then None
    else
      val marginMs = settings.expiryMargin.toMillis
      val delayMs  =
        if remainingMs > marginMs
        then math.max(500L, remainingMs - marginMs)
        else math.max(500L, (remainingMs * 3L) / 4L)
      Some(delayMs)

  private def scheduleRootRenewal(tokens: Tokens): Unit =
    Option(renewTaskRef.getAndSet(null)).foreach(_.cancel(false): Unit)
    JwtExpiry.extractExpiry(tokens.access).foreach { exp =>
      val prevExpMs = rootLastExpMs.get()
      computeRenewalDelayMs(exp, System.currentTimeMillis(), prevExpMs).foreach { delayMs =>
        rootLastExpMs.set(exp.toEpochMilli)
        if !closedFlag.get() then
          val task = scheduler.schedule(
            (() => triggerRootRenewal(): Unit): Runnable,
            delayMs,
            TimeUnit.MILLISECONDS,
          )
          renewTaskRef.set(task)
      }
    }

  private def triggerRootRenewal(): Unit =
    if !closedFlag.get() && rootRenewing.compareAndSet(false, true) then
      val conn = currentConn.get()
      if conn == null || conn.closed.get() then rootRenewing.set(false)
      else
        val renewFut =
          rootTokensRef.get() match
            case Some(toks) => refreshOrFullAuth(conn, toks)
            case None       => resolveAndAuthenticate(conn, None)
        renewFut.whenComplete { (_, _) =>
          rootRenewing.set(false)
        }: Unit

  private def scheduleSessionRenewal(sessionId: UUID, tokens: Tokens): Unit =
    cancelSessionRenewal(sessionId)
    JwtExpiry.extractExpiry(tokens.access).foreach { exp =>
      val prevExpMs = Option(sessionLastExpMs.get(sessionId)).map(_.longValue()).getOrElse(0L)
      computeRenewalDelayMs(exp, System.currentTimeMillis(), prevExpMs).foreach { delayMs =>
        sessionLastExpMs.put(sessionId, java.lang.Long.valueOf(exp.toEpochMilli)): Unit
        if !closedFlag.get() && sessions.containsKey(sessionId) then
          val task = scheduler.schedule(
            (() => triggerSessionRenewal(sessionId): Unit): Runnable,
            delayMs,
            TimeUnit.MILLISECONDS,
          )
          Option(sessionRenewTasks.put(sessionId, task)).foreach(_.cancel(false): Unit)
      }
    }

  private def cancelSessionRenewal(sessionId: UUID): Unit =
    Option(sessionRenewTasks.remove(sessionId)).foreach(_.cancel(false): Unit)

  private def triggerSessionRenewal(sessionId: UUID): Unit =
    val gate = sessionRenewing.computeIfAbsent(sessionId, _ => new AtomicBoolean(false))
    if !closedFlag.get() && gate.compareAndSet(false, true) then
      val conn = currentConn.get()
      val snap = sessions.get(sessionId)
      if conn == null || conn.closed.get() || snap == null || failedSessions.containsKey(sessionId) then gate.set(false)
      else
        val fut =
          snap.tokens match
            case Some(toks) =>
              refreshOrReauthSession(conn, snap, toks, SurrealError.NotSent("Session token expired"))
            case None       =>
              CompletableFuture.completedFuture(())
        fut.whenComplete { (_, _) =>
          gate.set(false)
        }: Unit

  private def scheduleKeepalive(): Unit =
    Option(pingTaskRef.getAndSet(null)).foreach(_.cancel(false): Unit)
    if settings.pingInterval > Duration.Zero && !closedFlag.get() then
      val intervalMs = settings.pingInterval.toMillis
      val task       = scheduler.scheduleWithFixedDelay(
        (() => {
          val conn = currentConn.get()
          if conn != null && !conn.closed.get() && !closedFlag.get() then
            sendOnConnection(conn, RpcRequest("ping"), settings.pongTimeout).whenComplete { (_, ex) =>
              if ex != null && !closedFlag.get()
              then handleConnectionLoss(conn, unwrap(ex))
            }: Unit
        }): Runnable,
        intervalMs,
        intervalMs,
        TimeUnit.MILLISECONDS,
      )
      pingTaskRef.set(task)

  private def handleConnectionLoss(conn: ConnectionState, cause: Throwable): Unit =
    if !conn.closed.compareAndSet(false, true) then return
    val wasCurrent        = currentConn.compareAndSet(conn, null)
    val preparedReconnect =
      if !closedFlag.get() && wasCurrent && settings.reconnect.enabled then
        val fut = new CompletableFuture[ConnectionState]()
        if reconnectFuture.compareAndSet(null, fut) then Some(fut) else None
      else None
    failConnection(conn, cause, sendCloseFrame = false)
    pendingLive.clear()
    emitEvent(ObserverEvent.Disconnected(conn.generation, Option(cause.getMessage).getOrElse(cause.getClass.getSimpleName)))

    if !closedFlag.get() && wasCurrent then
      preparedReconnect match
        case Some(fut)                           => runReconnectLoop(fut, cause)
        case None if !settings.reconnect.enabled =>
          liveById.values().forEach(_.queue.fail(SurrealError.ConnectionFailed("Connection lost and reconnect is disabled", cause)))
          liveById.clear()
        case None                                => ()

  private def runReconnectLoop(fut: CompletableFuture[ConnectionState], cause: Throwable): Unit =
    def loop(attempt: Int): Unit =
      if closedFlag.get() then
        reconnectFuture.compareAndSet(fut, null): Unit
        fut.completeExceptionally(SurrealError.NotSent("Client closed")): Unit
      else if settings.reconnect.maxAttempts.exists(max => attempt > max) then
        val err = SurrealError.ConnectionFailed(s"Reconnect failed after ${attempt - 1} attempts", cause)
        reconnectFuture.compareAndSet(fut, null): Unit
        fut.completeExceptionally(err): Unit
        liveById.values().forEach(_.queue.fail(err))
        liveById.clear()
      else
        val delay = settings.reconnect.delayForAttempt(attempt, ThreadLocalRandom.current().nextDouble())
        emitEvent(ObserverEvent.Reconnecting(attempt, delay))
        scheduler.schedule(
          (() => {
            if !closedFlag.get() then
              connectAndHandshake(Some(cause)).whenComplete { (newConn, ex) =>
                if ex != null then loop(attempt + 1)
                else if closedFlag.get() then
                  failConnection(newConn, SurrealError.NotSent("Client closed"), sendCloseFrame = true)
                  reconnectFuture.compareAndSet(fut, null): Unit
                  fut.completeExceptionally(SurrealError.NotSent("Client closed")): Unit
                else
                  currentConn.set(newConn)
                  reconnectFuture.compareAndSet(fut, null): Unit
                  fut.complete(newConn): Unit
              }: Unit
          }): Runnable,
          delay.toMillis,
          TimeUnit.MILLISECONDS,
        ): Unit

    loop(1)
  end runReconnectLoop

  private def failConnection(conn: ConnectionState, cause: Throwable, sendCloseFrame: Boolean): Unit =
    conn.closed.set(true)
    val queued = Vector.newBuilder[OutboundItem]
    conn.writeLock.synchronized {
      while !conn.writeQueue.isEmpty do queued += conn.writeQueue.removeFirst()
      conn.writing = false
    }
    queued.result().foreach { item =>
      if item.state.compareAndSet(StateQueued, StateDone)
      then item.onWriteFailed(SurrealError.NotSent("Connection lost before request was written", cause))
    }
    conn.inFlight.forEach { (id, pending) =>
      if conn.inFlight.remove(id, pending) then
        val prev = pending.state.getAndSet(StateDone)
        if prev == StateQueued
        then pending.promise.completeExceptionally(SurrealError.NotSent("Connection lost before request was written", cause)): Unit
        else pending.promise.completeExceptionally(SurrealError.OutcomeUnknown("Connection lost while request was in flight", cause)): Unit
    }
    conn.streams.forEach { (id, stream) =>
      if conn.streams.remove(id, stream)
      then stream.queue.fail(SurrealError.OutcomeUnknown("Connection lost during query_stream", cause))
    }
    try
      if sendCloseFrame
      then conn.ws.sendClose(WebSocket.NORMAL_CLOSURE, "closing"): Unit
      else conn.ws.abort()
    catch case _: Throwable => ()
  end failConnection

  private def sendBestEffortKill(liveId: UUID, sessionId: Option[UUID]): Unit =
    val conn = currentConn.get()
    if conn != null && !conn.closed.get() && !closedFlag.get() then
      sendOnConnection(conn, RpcRequest("kill", Vector(RpcParam.value(SurrealValue.Uuid(liveId))), sessionId), 5.seconds).whenComplete((_, _) => ()): Unit

  private def emitEvent(event: ObserverEvent): Unit =
    try eventSink(event)
    catch case _: Throwable => ()

  private def dispatchInboundFrame(conn: ConnectionState, bytes: Array[Byte], length: Int): Unit =
    val reader = new CborReader(bytes, length, true)
    reader.readMapHeader(FieldPath.Root) match
      case Left(err)    =>
        handleConnectionLoss(conn, SurrealError.ProtocolViolation(s"Corrupt CBOR envelope: ${err.message}"))
      case Right(count) =>
        var idOpt: Option[SurrealValue]    = None
        var resultSlice: Option[CborSlice] = None
        var errorVal: Option[SurrealValue] = None
        var remaining                      = count
        var done                           = false
        var parseErr                       = Option.empty[String]
        while !done && parseErr.isEmpty do
          if count < 0 then
            if reader.isBreak then
              reader.consumeBreak(FieldPath.Root) match
                case Left(e)  => parseErr = Some(e.message)
                case Right(_) => done = true
          else if remaining <= 0 then done = true
          if !done && parseErr.isEmpty then
            reader.readMapKey(FieldPath.Root) match
              case Left(e)         => parseErr = Some(e.message)
              case Right("id")     =>
                reader.readValue(FieldPath.Root.field("id")) match
                  case Left(e)  => parseErr = Some(e.message)
                  case Right(v) => idOpt = Some(v)
              case Right("error")  =>
                reader.readValue(FieldPath.Root.field("error")) match
                  case Left(e)  => parseErr = Some(e.message)
                  case Right(v) => errorVal = Some(v)
              case Right("result") =>
                val start = reader.position
                reader.skipValue(FieldPath.Root.field("result")) match
                  case Left(e)  => parseErr = Some(e.message)
                  case Right(_) => resultSlice = Some(CborSlice(bytes, start, reader.position))
              case Right(other)    =>
                reader.skipValue(FieldPath.Root.field(other)) match
                  case Left(e)  => parseErr = Some(e.message)
                  case Right(_) => ()
            if count >= 0
            then remaining -= 1
        parseErr match
          case Some(msg) =>
            handleConnectionLoss(conn, SurrealError.ProtocolViolation(s"Corrupt CBOR response: $msg"))
          case None      =>
            idOpt match
              case Some(SurrealValue.Int64(reqId))                          =>
                dispatchByRequestId(conn, reqId, resultSlice, errorVal)
              case None | Some(SurrealValue.NullVal | SurrealValue.NoneVal) =>
                resultSlice.foreach(slice => dispatchLiveNotification(slice))
              case Some(_)                                                  =>
                ()
  end dispatchInboundFrame

  private def dispatchByRequestId(
      conn: ConnectionState,
      reqId: Long,
      resultSlice: Option[CborSlice],
      errorVal: Option[SurrealValue],
  ): Unit =
    val pending = conn.inFlight.remove(reqId)
    if pending != null then
      pending.state.set(StateDone)
      errorVal match
        case Some(errObj) =>
          pending.promise.completeExceptionally(SurrealError.parseServerError(errObj)): Unit
        case None         =>
          resultSlice match
            case Some(slice) => pending.promise.complete(slice): Unit
            case None        => pending.promise.completeExceptionally(SurrealError.ProtocolViolation("Response missing both result and error")): Unit
    else
      val stream = conn.streams.get(reqId)
      if stream != null then
        errorVal match
          case Some(errObj) =>
            conn.streams.remove(reqId, stream): Unit
            stream.queue.fail(SurrealError.parseServerError(errObj))
          case None         =>
            resultSlice match
              case None        =>
                conn.streams.remove(reqId, stream): Unit
                stream.queue.fail(SurrealError.ProtocolViolation("query_stream frame missing result"))
              case Some(slice) =>
                parseQueryStreamFrame(slice) match
                  case Left(err)          =>
                    conn.streams.remove(reqId, stream): Unit
                    stream.queue.fail(err)
                  case Right(None)        =>
                    ()
                  case Right(Some(frame)) =>
                    val offered = stream.queue.offer(frame)
                    if !offered then
                      conn.streams.remove(reqId, stream): Unit
                      val cancelReq = RpcRequest("query_cancel", Vector(RpcParam.value(SurrealValue.Int64(reqId))), stream.sessionId)
                      sendOnConnection(conn, cancelReq, 5.seconds).whenComplete((_, _) => ()): Unit
                    else
                      frame match
                        case _: QueryStreamFrame.End =>
                          conn.streams.remove(reqId, stream): Unit
                          stream.queue.complete()
                        case _                       => ()
  end dispatchByRequestId

  private def dispatchLiveNotification(slice: CborSlice): Unit =
    parseLiveFrame(slice).foreach { frame =>
      val liveId = frame.liveId
      val reg    = liveById.get(liveId)
      if reg != null then
        if !reg.queue.offer(frame) then
          liveById.remove(liveId, reg): Unit
          sendBestEffortKill(liveId, reg.sessionId)
        else if frame.action == "KILLED" || frame.action == "ERROR" then
          liveById.remove(liveId, reg): Unit
          reg.queue.complete()
      else if inFlightLiveOpens.get() > 0 && (pendingLive.containsKey(liveId) || pendingLive.size() < MaxPendingLiveKeys) then
        val compact = compactLiveFrame(frame)
        val buf     = pendingLive.computeIfAbsent(liveId, _ => new ArrayDeque[LiveFrame](16))
        buf.synchronized {
          if buf.size() < settings.streamBuffer.livePendingCapacity
          then buf.addLast(compact)
        }
        val raced   = liveById.get(liveId)
        if raced != null then
          val drained = pendingLive.remove(liveId)
          if drained != null then
            drained.synchronized {
              while !drained.isEmpty do
                val f = drained.removeFirst()
                if !raced.queue.offer(f) then
                  liveById.remove(liveId, raced): Unit
                  sendBestEffortKill(liveId, raced.sessionId)
                  drained.clear()
                else
                  f match
                    case n: LiveFrame.Notification if n.action == "KILLED" || n.action == "ERROR" =>
                      liveById.remove(liveId, raced): Unit
                      raced.queue.complete()
                    case _                                                                        => ()
            }
    }
  end dispatchLiveNotification

  private def compactLiveFrame(frame: LiveFrame.Notification): LiveFrame.Notification =
    def compactSlice(sl: CborSlice): CborSlice =
      if sl.start == 0 && sl.end == sl.bytes.length then sl
      else
        val copy = Arrays.copyOfRange(sl.bytes, sl.start, sl.end)
        CborSlice(copy, 0, copy.length)
    frame.copy(
      record = frame.record.map(compactSlice),
      result = frame.result.map(compactSlice),
    )

  private def failIsolatedOversized(conn: ConnectionState, idVal: SurrealValue, receivedBytes: Long): Unit =
    val err = SurrealError.MessageTooLarge(receivedBytes, settings.maxMessageBytes)
    idVal match
      case SurrealValue.Int64(reqId) =>
        val pending = conn.inFlight.remove(reqId)
        if pending != null then
          pending.state.set(StateDone)
          pending.promise.completeExceptionally(err): Unit
        else
          val stream = conn.streams.remove(reqId)
          if stream != null then
            stream.queue.fail(err)
            val cancelReq = RpcRequest("query_cancel", Vector(RpcParam.value(SurrealValue.Int64(reqId))), stream.sessionId)
            sendOnConnection(conn, cancelReq, 5.seconds).whenComplete((_, _) => ()): Unit
      case _                         => ()

  private final class FrameListener extends WebSocket.Listener:
    private val connRef       = new AtomicReference[ConnectionState](null)
    private var buf           = new Array[Byte](0)
    private var len           = 0
    private var oversized     = false
    private var oversizedSize = 0L
    private var oversizedId   = Option.empty[SurrealValue]

    def attach(conn: ConnectionState): Unit =
      connRef.set(conn)
      conn.ws.request(1)

    override def onOpen(webSocket: WebSocket): Unit = ()

    override def onBinary(webSocket: WebSocket, data: ByteBuffer, last: Boolean): CompletionStage[?] =
      val conn = connRef.get()
      if conn == null || conn.closed.get() then return CompletableFuture.completedFuture(null)

      val chunkLen = data.remaining()
      if !oversized then
        if len.toLong + chunkLen.toLong > settings.maxMessageBytes.toLong then
          val prefixCap = 4096
          val prefixLen = math.min(prefixCap, math.min(Int.MaxValue.toLong, len.toLong + chunkLen.toLong).toInt)
          val prefix    = new Array[Byte](prefixLen)
          val fromOld   = math.min(len, prefixLen)
          if fromOld > 0
          then System.arraycopy(buf, 0, prefix, 0, fromOld)
          val fromNew   = prefixLen - fromOld
          if fromNew > 0
          then data.get(prefix, fromOld, fromNew): Unit
          data.position(data.limit()): Unit

          oversizedId = CborReader.extractTopLevelId(prefix, prefixLen)
          oversizedSize = len.toLong + chunkLen.toLong
          buf = EmptyBytes
          len = 0
          oversized = true

          if oversizedId.isEmpty || oversizedSize > ClientSettings.HardMaxMessageBytes.toLong then
            handleConnectionLoss(conn, SurrealError.MessageTooLarge(oversizedSize, settings.maxMessageBytes))
            return CompletableFuture.completedFuture(null)
          else if last then
            oversizedId.foreach(id => failIsolatedOversized(conn, id, oversizedSize))
            oversized = false
            oversizedSize = 0L
            oversizedId = None
        else
          ensureCapacity(len + chunkLen)
          data.get(buf, len, chunkLen): Unit
          len += chunkLen
          if last then
            val msgBytes = Arrays.copyOf(buf, len)
            val msgLen   = len
            len = 0
            if buf.length > 65536
            then buf = EmptyBytes
            dispatchInboundFrame(conn, msgBytes, msgLen)
      else
        oversizedSize += chunkLen.toLong
        data.position(data.limit()): Unit
        if oversizedSize > ClientSettings.HardMaxMessageBytes.toLong then
          handleConnectionLoss(conn, SurrealError.MessageTooLarge(oversizedSize, settings.maxMessageBytes))
          return CompletableFuture.completedFuture(null)
        else if last then
          oversizedId.foreach(id => failIsolatedOversized(conn, id, oversizedSize))
          oversized = false
          oversizedSize = 0L
          oversizedId = None

      webSocket.request(1)
      CompletableFuture.completedFuture(null)
    end onBinary

    override def onText(webSocket: WebSocket, data: CharSequence, last: Boolean): CompletionStage[?] =
      val conn = connRef.get()
      if conn != null
      then handleConnectionLoss(conn, SurrealError.ProtocolViolation("Received unexpected WebSocket text frame on cbor.2 connection"))
      CompletableFuture.completedFuture(null)

    override def onClose(webSocket: WebSocket, statusCode: Int, reason: String): CompletionStage[?] =
      val conn = connRef.get()
      if conn != null
      then handleConnectionLoss(conn, SurrealError.ConnectionFailed(s"WebSocket closed ($statusCode): $reason"))
      CompletableFuture.completedFuture(null)

    override def onError(webSocket: WebSocket, error: Throwable): Unit =
      val conn = connRef.get()
      if conn != null
      then handleConnectionLoss(conn, SurrealError.ConnectionFailed("WebSocket transport error", error))

    private def ensureCapacity(need: Int): Unit =
      if need > buf.length then
        var next = math.max(1024, buf.length << 1)
        while next < need do next = math.min(settings.maxMessageBytes, next << 1)
        buf = Arrays.copyOf(buf, math.max(next, need))
  end FrameListener

object WebSocketTransport:
  private val EmptyBytes: Array[Byte]  = new Array[Byte](0)
  private val SyncWriteOk: AnyRef      = new AnyRef
  private val SyncAsyncHandoff: AnyRef = new AnyRef
  private val MaxPendingLiveKeys: Int  = 64

  private val StateQueued: Int   = 0
  private val StateWriting: Int  = 1
  private val StateInFlight: Int = 2
  private val StateDone: Int     = 3

  def connect(
      settings: ClientSettings,
      authFetcher: Option[() => CompletableFuture[Auth]] = None,
      eventSink: ObserverEvent => Unit = _ => (),
  ): CompletableFuture[WebSocketTransport] =
    val transport = new WebSocketTransport(settings, authFetcher, eventSink, wsOpener = None)
    transport.start()

  private[surreal4s] def connectWithOpener(
      settings: ClientSettings,
      opener: WebSocket.Listener => CompletableFuture[WebSocket],
      authFetcher: Option[() => CompletableFuture[Auth]] = None,
      eventSink: ObserverEvent => Unit = _ => (),
  ): CompletableFuture[WebSocketTransport] =
    val transport = new WebSocketTransport(settings, authFetcher, eventSink, wsOpener = Some(opener))
    transport.start()

  private final class ConnectionState(val generation: Long, val ws: WebSocket):
    val closed     = new AtomicBoolean(false)
    val writeLock  = new AnyRef
    val writeQueue = new ArrayDeque[OutboundItem]()
    var writing    = false
    val inFlight   = new ConcurrentHashMap[Long, PendingRpc]()
    val streams    = new ConcurrentHashMap[Long, ActiveQueryStream]()

  private final class OutboundItem(
      val bytes: Array[Byte],
      val state: AtomicInteger,
      val onWriteFailed: Throwable => Unit,
  )

  private final class PendingRpc(
      val id: Long,
      val promise: CompletableFuture[CborSlice],
      val state: AtomicInteger,
  )

  private final class ActiveQueryStream(
      val id: Long,
      val queue: BoundedAsyncQueue[QueryStreamFrame],
      val sessionId: Option[UUID],
  )

  private[surreal4s] def encodeRequest(reqId: Long, request: RpcRequest): Array[Byte] =
    val writer = new CborWriter(128, true)
    val count  =
      2 +
        (if request.params.nonEmpty then 1 else 0) +
        (if request.sessionId.isDefined then 1 else 0) +
        (if request.txId.isDefined then 1 else 0)
    writer.writeMapHeader(count)
    writer.writeText("id")
    writer.writeInt64(reqId)
    writer.writeText("method")
    writer.writeText(request.method)
    if request.params.nonEmpty then
      writer.writeText("params")
      writer.writeArrayHeader(request.params.size)
      request.params.foreach(_.writeTo(writer))
    request.sessionId.foreach { sid =>
      writer.writeText("session")
      writer.writeUuid(sid)
    }
    request.txId.foreach { tid =>
      writer.writeText("txn")
      writer.writeUuid(tid)
    }
    writer.toByteArray

  private[surreal4s] def authToSurrealValue(auth: Auth): SurrealValue =
    auth match
      case Auth.Root(user, pass)               =>
        SurrealValue.obj("user" -> SurrealValue.Str(user), "pass" -> SurrealValue.Str(pass))
      case Auth.Namespace(ns, user, pass)      =>
        SurrealValue.obj("ns" -> SurrealValue.Str(ns), "user" -> SurrealValue.Str(user), "pass" -> SurrealValue.Str(pass))
      case Auth.Database(ns, db, user, pass)   =>
        SurrealValue.obj("ns" -> SurrealValue.Str(ns), "db" -> SurrealValue.Str(db), "user" -> SurrealValue.Str(user), "pass" -> SurrealValue.Str(pass))
      case Auth.Record(ns, db, access, params) =>
        val base = Vector(
          "ns" -> SurrealValue.Str(ns),
          "db" -> SurrealValue.Str(db),
          "ac" -> SurrealValue.Str(access),
        )
        SurrealValue.Obj(base ++ params.toVector)
      case Auth.Token(tok)                     =>
        SurrealValue.Str(tok)
      case Auth.None                           =>
        SurrealValue.NoneVal

  private[surreal4s] def parseTokensSlice(slice: CborSlice): Either[SurrealError, Tokens] =
    val reader = new CborReader(slice.bytes, slice.end, true)
    reader.seek(slice.start)
    reader.readValue(FieldPath.Root) match
      case Left(err)                    => Left(SurrealError.DecodingFailed(err))
      case Right(SurrealValue.Str(tok)) =>
        Right(Tokens(tok, None))
      case Right(obj: SurrealValue.Obj) =>
        val access  = obj.field("access").collect { case SurrealValue.Str(s) => s }
        val refresh = obj.field("refresh").collect { case SurrealValue.Str(s) => s }
        access match
          case Some(a) => Right(Tokens(a, refresh))
          case None    => Left(SurrealError.ProtocolViolation("Auth response object missing 'access' token"))
      case Right(other)                 =>
        Left(SurrealError.ProtocolViolation(s"Unexpected auth response type: ${other.typeName}"))

  private[surreal4s] def parseQueryStreamFrame(slice: CborSlice): Either[SurrealError, Option[QueryStreamFrame]] =
    val reader = new CborReader(slice.bytes, slice.end, true)
    reader.seek(slice.start)
    reader.readMapHeader(FieldPath.Root) match
      case Left(err)    => Left(SurrealError.ProtocolViolation(s"Malformed query_stream frame: ${err.message}"))
      case Right(count) =>
        var streamTag = Option.empty[String]
        var version   = 0
        var stmts     = 0
        var index     = 0
        var results   = 0
        var time      = ""
        var stmtType  = Option.empty[String]
        var single    = false
        var errOpt    = Option.empty[SurrealError.ServerError]
        var valuesSl  = Option.empty[CborSlice]
        var valueSl   = Option.empty[CborSlice]
        var remaining = count
        var done      = false
        var parseErr  = Option.empty[String]
        while !done && parseErr.isEmpty do
          if count < 0 then
            if reader.isBreak then
              reader.consumeBreak(FieldPath.Root) match
                case Left(e)  => parseErr = Some(e.message)
                case Right(_) => done = true
          else if remaining <= 0 then done = true
          if !done && parseErr.isEmpty then
            reader.readMapKey(FieldPath.Root) match
              case Left(e)             => parseErr = Some(e.message)
              case Right("stream")     =>
                reader.readString(FieldPath.Root.field("stream")) match
                  case Left(e)  => parseErr = Some(e.message)
                  case Right(s) => streamTag = Some(s)
              case Right("version")    =>
                reader.readInt(FieldPath.Root.field("version")) match
                  case Left(e)  => parseErr = Some(e.message)
                  case Right(v) => version = v
              case Right("statements") =>
                reader.readInt(FieldPath.Root.field("statements")) match
                  case Left(e)  => parseErr = Some(e.message)
                  case Right(v) => stmts = v
              case Right("index")      =>
                reader.readInt(FieldPath.Root.field("index")) match
                  case Left(e)  => parseErr = Some(e.message)
                  case Right(v) => index = v
              case Right("results")    =>
                reader.readInt(FieldPath.Root.field("results")) match
                  case Left(e)  => parseErr = Some(e.message)
                  case Right(v) => results = v
              case Right("time")       =>
                reader.readString(FieldPath.Root.field("time")) match
                  case Left(e)  => parseErr = Some(e.message)
                  case Right(s) => time = s
              case Right("type")       =>
                if reader.isNullOrNone then reader.consumeNullOrNone(FieldPath.Root.field("type")): Unit
                else
                  reader.readString(FieldPath.Root.field("type")) match
                    case Left(e)  => parseErr = Some(e.message)
                    case Right(s) => stmtType = Some(s)
              case Right("single")     =>
                reader.readBoolean(FieldPath.Root.field("single")) match
                  case Left(e)  => parseErr = Some(e.message)
                  case Right(b) => single = b
              case Right("values")     =>
                val st = reader.position
                reader.skipValue(FieldPath.Root.field("values")) match
                  case Left(e)  => parseErr = Some(e.message)
                  case Right(_) => valuesSl = Some(CborSlice(slice.bytes, st, reader.position))
              case Right("value")      =>
                val st = reader.position
                reader.skipValue(FieldPath.Root.field("value")) match
                  case Left(e)  => parseErr = Some(e.message)
                  case Right(_) => valueSl = Some(CborSlice(slice.bytes, st, reader.position))
              case Right("error")      =>
                if reader.isNullOrNone then reader.consumeNullOrNone(FieldPath.Root.field("error")): Unit
                else
                  reader.readValue(FieldPath.Root.field("error")) match
                    case Left(e)  => parseErr = Some(e.message)
                    case Right(v) => errOpt = Some(SurrealError.parseServerError(v))
              case Right(unknown)      =>
                reader.skipValue(FieldPath.Root.field(unknown)) match
                  case Left(e)  => parseErr = Some(e.message)
                  case Right(_) => ()
            if count >= 0
            then remaining -= 1
        parseErr match
          case Some(msg) => Left(SurrealError.ProtocolViolation(s"Invalid query_stream frame: $msg"))
          case None      =>
            streamTag match
              case Some("begin")    =>
                if version != 1
                then Left(SurrealError.ProtocolViolation(s"Unsupported query_stream version: $version"))
                else Right(Some(QueryStreamFrame.Begin(version, stmts)))
              case Some("rows")     =>
                valuesSl match
                  case Some(sl) => Right(Some(QueryStreamFrame.Rows(index, sl)))
                  case None     => Left(SurrealError.ProtocolViolation("query_stream rows frame missing 'values'"))
              case Some("value")    =>
                valueSl match
                  case Some(sl) => Right(Some(QueryStreamFrame.Value(index, sl)))
                  case None     => Left(SurrealError.ProtocolViolation("query_stream value frame missing 'value'"))
              case Some("finished") =>
                Right(Some(QueryStreamFrame.Finished(index, time, stmtType, single, errOpt)))
              case Some("end")      =>
                Right(Some(QueryStreamFrame.End(results, time, errOpt)))
              case Some(_)          =>
                Right(None)
              case None             =>
                Left(SurrealError.ProtocolViolation("query_stream frame missing 'stream' tag"))
  end parseQueryStreamFrame

  private[surreal4s] def parseLiveFrame(slice: CborSlice): Option[LiveFrame.Notification] =
    val reader = new CborReader(slice.bytes, slice.end, true)
    reader.seek(slice.start)
    reader.readMapHeader(FieldPath.Root) match
      case Left(_)      => None
      case Right(count) =>
        var idOpt     = Option.empty[UUID]
        var actionOpt = Option.empty[String]
        var recOpt    = Option.empty[CborSlice]
        var resOpt    = Option.empty[CborSlice]
        var remaining = count
        var done      = false
        while !done do
          if count < 0 then
            if reader.isBreak then
              reader.consumeBreak(FieldPath.Root): Unit
              done = true
          else if remaining <= 0 then done = true
          if !done then
            reader.readMapKey(FieldPath.Root) match
              case Left(_)         => done = true
              case Right("id")     =>
                reader.readValue(FieldPath.Root.field("id")) match
                  case Right(SurrealValue.Uuid(u)) => idOpt = Some(u)
                  case Right(SurrealValue.Str(s))  =>
                    try idOpt = Some(UUID.fromString(s))
                    catch case _: IllegalArgumentException => ()
                  case _                           => ()
              case Right("action") =>
                reader.readString(FieldPath.Root.field("action")) match
                  case Right(s) => actionOpt = Some(s)
                  case Left(_)  => ()
              case Right("record") =>
                val st = reader.position
                if reader.skipValue(FieldPath.Root.field("record")).isRight
                then recOpt = Some(CborSlice(slice.bytes, st, reader.position))
              case Right("result") =>
                val st = reader.position
                if reader.skipValue(FieldPath.Root.field("result")).isRight
                then resOpt = Some(CborSlice(slice.bytes, st, reader.position))
              case Right(other)    =>
                reader.skipValue(FieldPath.Root.field(other)): Unit
            if count >= 0
            then remaining -= 1
        for
          id     <- idOpt
          action <- actionOpt
        yield
          val fullReader = new CborReader(slice.bytes, slice.end, true)
          fullReader.seek(slice.start)
          val raw        = fullReader.readValue(FieldPath.Root).getOrElse(SurrealValue.NoneVal)
          LiveFrame.Notification(id, action, recOpt, resOpt, raw)
  end parseLiveFrame

  private def unwrap(ex: Throwable): Throwable =
    ex match
      case e: CompletionException if e.getCause != null => unwrap(e.getCause)
      case e: ExecutionException if e.getCause != null  => unwrap(e.getCause)
      case other                                        => other
