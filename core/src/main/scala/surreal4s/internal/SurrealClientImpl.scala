package surreal4s.internal

import java.util.UUID
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}

import scala.concurrent.duration.*

import surreal4s.*
import surreal4s.codec.*
import surreal4s.sql.{Identifier, RenderedSql, Sql}

private[surreal4s] final class TransactionState(
    val id: UUID,
    val sessionId: Option[UUID],
    val generation: Long,
):
  private val finalized = new AtomicBoolean(false)

  def isActive: Boolean = !finalized.get()

  def markFinalized(): Boolean = finalized.compareAndSet(false, true)

private[surreal4s] final class SurrealClientImpl[F[*], S[*]](
    val transport: Transport,
    val observer: Observer[F],
    drainTransportEvents: () => F[Unit],
)(using val F: Effect[F], val S: StreamBridge[F, S])
    extends SurrealConnectionOpsImpl[F, S](transport, observer, sessionIdOpt = None, drainTransportEvents), SurrealClient[F, S]:

  def settings: ClientSettings = transport.settings

  def version: F[ServerVersion] =
    F.flatMap(sendRpcObserved(RpcRequest("version"), settings.requestTimeout, unsafeSql = false)) { slice =>
      val reader = new CborReader(slice.bytes, slice.end, true)
      reader.seek(slice.start)
      reader.readString(FieldPath.Root) match
        case Left(err)  => F.raiseError(SurrealError.DecodingFailed(err))
        case Right(raw) =>
          ServerVersion.parse(raw) match
            case Left(err)  => F.raiseError(err)
            case Right(ver) => F.pure(ver)
    }

  def ping: F[Boolean] =
    F.handleErrorWith(F.map(pingOrRaise(settings.pongTimeout))(_ => true))(_ => F.pure(false))

  def pingOrRaise(timeout: FiniteDuration): F[Unit] =
    F.void(sendRpcObserved(RpcRequest("ping"), timeout, unsafeSql = false))

  def withSession[A](clone: Boolean = false)(body: SurrealSession[F, S] => F[A]): F[A] =
    F.suspend {
      val sid                                  = UUID.randomUUID()
      val acquire: F[SurrealSessionImpl[F, S]] =
        F.flatMap(sendRpcObserved(RpcRequest("attach", Vector.empty, Some(sid)), settings.requestTimeout, unsafeSql = false)) { _ =>
          val baseSnap = SessionSnapshot(sid)
          transport.registerSession(baseSnap)
          val session  = new SurrealSessionImpl[F, S](transport, observer, sid, drainTransportEvents)
          if clone then cloneRootState(session).mapTo(session)
          else F.pure(session)
        }

      F.bracketCase(acquire)(body) { (session, _) =>
        F.suspend {
          F.flatMap(F.delay(transport.unregisterSession(session.sessionId))) { _ =>
            if transport.isClosed
            then F.unit
            else F.handleErrorWith(F.void(sendRpcObserved(RpcRequest("detach", Vector.empty, Some(session.sessionId)), 5.seconds, unsafeSql = false)))(_ => F.unit)
          }
        }
      }
    }

  private def cloneRootState(session: SurrealSessionImpl[F, S]): F[Unit] =
    val useStep  =
      if settings.effectiveNamespace.isDefined || settings.effectiveDatabase.isDefined
      then session.use(settings.effectiveNamespace, settings.effectiveDatabase)
      else F.unit
    val authStep =
      settings.auth match
        case Auth.None       => F.unit
        case Auth.Token(tok) => session.authenticate(tok)
        case other           => F.void(session.signin(other))
    F.flatMap(useStep) { _ =>
      F.flatMap(authStep) { _ =>
        settings.initialVariables.foldLeft(F.unit) { case (acc, (k, v)) =>
          F.flatMap(acc)(_ => session.set[SurrealValue](k, v))
        }
      }
    }

  extension [A](fa: F[A]) private def mapTo[B](b: B): F[B] = F.map(fa)(_ => b)

  def close: F[Unit] =
    F.flatMap(F.fromCompletableFuture(transport.close()))(_ => drainTransportEvents())

private[surreal4s] final class SurrealSessionImpl[F[*], S[*]](
    transport: Transport,
    observer: Observer[F],
    val sessionId: UUID,
    drainTransportEvents: () => F[Unit],
)(using F: Effect[F], S: StreamBridge[F, S])
    extends SurrealConnectionOpsImpl[F, S](transport, observer, sessionIdOpt = Some(sessionId), drainTransportEvents), SurrealSession[F, S]:

  def use(namespace: Option[String], database: Option[String]): F[Unit] =
    val nsVal = namespace.map(SurrealValue.Str(_)).getOrElse(SurrealValue.NullVal)
    val dbVal = database.map(SurrealValue.Str(_)).getOrElse(SurrealValue.NullVal)
    F.flatMap(sendRpcObserved(RpcRequest("use", RpcParam.fromValues(Vector(nsVal, dbVal)), Some(sessionId)), transport.settings.requestTimeout, unsafeSql = false)) { _ =>
      F.delay(transport.updateSession(sessionId)(_.copy(namespace = namespace, database = database)))
    }

  def signin(auth: Auth): F[Tokens] =
    val param = WebSocketTransport.authToSurrealValue(auth)
    F.flatMap(sendRpcObserved(RpcRequest("signin", Vector(RpcParam.value(param)), Some(sessionId)), transport.settings.requestTimeout, unsafeSql = false)) { slice =>
      WebSocketTransport.parseTokensSlice(slice) match
        case Left(err)   => F.raiseError(err)
        case Right(toks) =>
          F.map(F.delay(transport.updateSession(sessionId)(_.copy(auth = auth, tokens = Some(toks)))))(_ => toks)
    }

  def signup(auth: Auth.Record): F[Tokens] =
    val param = WebSocketTransport.authToSurrealValue(auth)
    F.flatMap(sendRpcObserved(RpcRequest("signup", Vector(RpcParam.value(param)), Some(sessionId)), transport.settings.requestTimeout, unsafeSql = false)) { slice =>
      WebSocketTransport.parseTokensSlice(slice) match
        case Left(err)   => F.raiseError(err)
        case Right(toks) =>
          val storedAuth = if toks.refresh.isDefined then auth else Auth.Token(toks.access)
          F.map(F.delay(transport.updateSession(sessionId)(_.copy(auth = storedAuth, tokens = Some(toks)))))(_ => toks)
    }

  def authenticate(token: String): F[Unit] =
    F.flatMap(
      sendRpcObserved(RpcRequest("authenticate", Vector(RpcParam.value(SurrealValue.Str(token))), Some(sessionId)), transport.settings.requestTimeout, unsafeSql = false)
    ) { _ =>
      val toks = Tokens(token, None)
      F.delay(transport.updateSession(sessionId)(_.copy(auth = Auth.Token(token), tokens = Some(toks))))
    }

  def invalidate: F[Unit] =
    F.flatMap(sendRpcObserved(RpcRequest("invalidate", Vector.empty, Some(sessionId)), transport.settings.requestTimeout, unsafeSql = false)) { _ =>
      F.delay(transport.updateSession(sessionId)(_.copy(auth = Auth.None, tokens = None)))
    }

  def set[A](name: String, value: A)(using enc: SurrealEncoder[A]): F[Unit] =
    F.suspend {
      val checked = Identifier.validateVariableName(name)
      val encoded = RpcParam.raw(CborCodec.encode(value, transport.settings.fieldNaming))
      F.flatMap(
        sendRpcObserved(
          RpcRequest("set", Vector(RpcParam.value(SurrealValue.Str(checked)), encoded), Some(sessionId)),
          transport.settings.requestTimeout,
          unsafeSql = false
        )
      ) { _ =>
        F.delay(transport.updateSession(sessionId)(s => s.copy(variables = s.variables.updated(checked, encoded))))
      }
    }

  def unset(name: String): F[Unit] =
    F.suspend {
      val checked = Identifier.validateVariableName(name)
      F.flatMap(
        sendRpcObserved(RpcRequest("unset", Vector(RpcParam.value(SurrealValue.Str(checked))), Some(sessionId)), transport.settings.requestTimeout, unsafeSql = false)
      ) { _ =>
        F.delay(transport.updateSession(sessionId)(s => s.copy(variables = s.variables.removed(checked))))
      }
    }

  def reset: F[Unit] =
    F.flatMap(sendRpcObserved(RpcRequest("reset", Vector.empty, Some(sessionId)), transport.settings.requestTimeout, unsafeSql = false)) { _ =>
      F.delay(transport.updateSession(sessionId)(_ => SessionSnapshot(sessionId)))
    }

private[surreal4s] final class SurrealTransactionImpl[F[*], S[*]](
    transport: Transport,
    observer: Observer[F],
    sessionIdOpt: Option[UUID],
    val state: TransactionState,
    drainTransportEvents: () => F[Unit],
)(using F: Effect[F], S: StreamBridge[F, S])
    extends SurrealOpsImpl[F, S](transport, observer, sessionIdOpt, Some(state), drainTransportEvents), SurrealTransaction[F, S]:
  def id: UUID          = state.id
  def isActive: Boolean = state.isActive

private[surreal4s] abstract class SurrealConnectionOpsImpl[F[*], S[*]](
    transport: Transport,
    observer: Observer[F],
    sessionIdOpt: Option[UUID],
    drainTransportEvents: () => F[Unit],
)(using F: Effect[F], S: StreamBridge[F, S])
    extends SurrealOpsImpl[F, S](transport, observer, sessionIdOpt, txStateOpt = None, drainTransportEvents), SurrealConnectionOps[F, S]:

  def run[A](function: String, args: SurrealValue*)(using dec: SurrealDecoder[A]): F[A] =
    runInternal[A](function, None, args.toVector)

  def run[A](function: String, version: String, args: SurrealValue*)(using dec: SurrealDecoder[A]): F[A] =
    runInternal[A](function, Some(version), args.toVector)

  private def runInternal[A](function: String, version: Option[String], args: Vector[SurrealValue])(using dec: SurrealDecoder[A]): F[A] =
    val params =
      if version.isEmpty && args.isEmpty then Vector(RpcParam.value(SurrealValue.Str(function)))
      else if args.isEmpty then RpcParam.fromValues(Vector(SurrealValue.Str(function), SurrealValue.Str(version.get)))
      else
        RpcParam.fromValues(
          Vector(
            SurrealValue.Str(function),
            version.map(SurrealValue.Str(_)).getOrElse(SurrealValue.NullVal),
            SurrealValue.Arr(args),
          )
        )
    F.flatMap(sendRpcObserved(RpcRequest("run", params, sessionIdOpt), transport.settings.requestTimeout, unsafeSql = false)) { slice =>
      decodeSlice(slice, dec, defaultNaming) match
        case Left(err) => F.raiseError(err)
        case Right(a)  => F.pure(a)
    }

  def transaction[A](options: TransactionOptions = TransactionOptions.default)(body: SurrealTransaction[F, S] => F[A]): F[A] =
    def attempt(retryNum: Int): F[A] =
      F.handleErrorWith(runTransactionOnce(options)(body)) { err =>
        val isConflict = err match
          case _: SurrealError.TransactionConflict                                  => true
          case SurrealError.StatementFailed(_: SurrealError.TransactionConflict, _) => true
          case _                                                                    => false
        if isConflict && retryNum < options.retryPolicy.maxRetries then
          val delay = options.retryPolicy.delayForRetry(retryNum + 1, ThreadLocalRandom.current().nextDouble())
          F.flatMap(F.sleep(delay))(_ => attempt(retryNum + 1))
        else F.raiseError(err)
      }
    attempt(0)

  private def runTransactionOnce[A](options: TransactionOptions)(body: SurrealTransaction[F, S] => F[A]): F[A] =
    val beginParams                              = encodeBeginOptions(options)
    val acquire: F[SurrealTransactionImpl[F, S]] =
      F.suspend {
        val genBefore = transport.generation
        F.flatMap(sendRpcObserved(RpcRequest("begin", beginParams, sessionIdOpt), transport.settings.requestTimeout, unsafeSql = false)) { slice =>
          parseBeginResult(slice) match
            case Left(err)   => F.raiseError(err)
            case Right(txId) =>
              val activeGen =
                if transport.generation == genBefore
                then genBefore
                else transport.generation
              val txState   = new TransactionState(txId, sessionIdOpt, activeGen)
              F.pure(new SurrealTransactionImpl[F, S](transport, observer, sessionIdOpt, txState, drainTransportEvents))
        }
      }

    def sendCancelBestEffort(txState: TransactionState): F[Unit] =
      F.suspend {
        if transport.isClosed || transport.generation != txState.generation then F.unit
        else
          val req = RpcRequest("cancel", Vector(RpcParam.value(SurrealValue.Uuid(txState.id))), sessionIdOpt, expectedGeneration = Some(txState.generation))
          F.handleErrorWith(F.void(sendRpcObserved(req, 5.seconds, unsafeSql = false)))(_ => F.unit)
      }

    F.bracketCase(acquire)(tx => body(tx)) { (tx, exitCase) =>
      exitCase match
        case ExitCase.Succeeded                      =>
          F.suspend {
            if tx.state.markFinalized() then
              val commitReq = RpcRequest(
                "commit",
                Vector(RpcParam.value(SurrealValue.Uuid(tx.state.id))),
                sessionIdOpt,
                expectedGeneration = Some(tx.state.generation),
              )
              F.void(sendRpcObserved(commitReq, transport.settings.requestTimeout, unsafeSql = false))
            else F.unit
          }
        case ExitCase.Errored(_) | ExitCase.Canceled =>
          F.suspend {
            if tx.state.markFinalized()
            then sendCancelBestEffort(tx.state)
            else F.unit
          }
    }
  end runTransactionOnce

  def live[A](table: Table[A]): LiveRead[F, S, A] =
    new LiveReadImpl[A](
      source = LiveSource.WholeTable(table),
      decoder = table.codec,
      expectedTable = Some(table.name),
      naming = table.naming,
      bufferCapacity = transport.settings.streamBuffer.capacity,
    )

  def live[A](query: TableQuery[A]): LiveRead[F, S, A] =
    new LiveReadImpl[A](
      source = LiveSource.FilteredTable(query),
      decoder = query.table.codec,
      expectedTable = Some(query.table.name),
      naming = query.table.naming,
      bufferCapacity = transport.settings.streamBuffer.capacity,
    )

  def liveQuery[A](sql: Sql)(using dec: SurrealDecoder[A]): LiveRead[F, S, A] =
    new LiveReadImpl[A](
      source = LiveSource.RawSql(sql),
      decoder = dec,
      expectedTable = None,
      naming = defaultNaming,
      bufferCapacity = transport.settings.streamBuffer.capacity,
    )

  private def encodeBeginOptions(options: TransactionOptions): Vector[RpcParam] =
    val fields = Vector.newBuilder[(String, SurrealValue)]
    options.isolation.foreach(iso => fields += ("isolation" -> SurrealValue.Str(iso.wireValue)))
    options.readOnly.foreach { ro =>
      val roFields  = Vector.newBuilder[(String, SurrealValue)]
      ro.maxStaleness.foreach { d =>
        val sd = SurrealDuration.fromFiniteDuration(d).fold(msg => throw new IllegalArgumentException(msg), identity)
        roFields += ("max_staleness" -> SurrealValue.Duration(sd))
      }
      if ro.strict
      then roFields += ("strict"  -> SurrealValue.Bool(true))
      val built     = roFields.result()
      if built.isEmpty
      then fields += ("read_only" -> SurrealValue.Bool(true))
      else fields += ("read_only" -> SurrealValue.Obj(built))
    }
    val all    = fields.result()
    if all.isEmpty
    then Vector.empty
    else Vector(RpcParam.value(SurrealValue.Obj(all)))

  private def parseBeginResult(slice: CborSlice): Either[SurrealError, UUID] =
    val reader = new CborReader(slice.bytes, slice.end, true)
    reader.seek(slice.start)
    reader.readValue(FieldPath.Root) match
      case Left(err)                    => Left(SurrealError.DecodingFailed(err))
      case Right(SurrealValue.Uuid(u))  => Right(u)
      case Right(obj: SurrealValue.Obj) =>
        obj.field("id") match
          case Some(SurrealValue.Uuid(u)) => Right(u)
          case Some(SurrealValue.Str(s))  =>
            try Right(UUID.fromString(s))
            catch case _: IllegalArgumentException => Left(SurrealError.ProtocolViolation(s"Invalid transaction UUID: $s"))
          case _                          => Left(SurrealError.ProtocolViolation("begin response object missing 'id' UUID"))
      case Right(SurrealValue.Str(s))   =>
        try Right(UUID.fromString(s))
        catch case _: IllegalArgumentException => Left(SurrealError.ProtocolViolation(s"Invalid transaction UUID: $s"))
      case Right(other)                 =>
        Left(SurrealError.ProtocolViolation(s"Unexpected begin response: ${other.typeName}"))

  private enum LiveSource[A]:
    case WholeTable(table: Table[A])
    case FilteredTable(query: TableQuery[A])
    case RawSql(sql: Sql)

  private final class LiveReadImpl[A](
      source: LiveSource[A],
      decoder: SurrealDecoder[A],
      expectedTable: Option[String],
      naming: FieldNaming,
      bufferCapacity: Int,
  ) extends LiveRead[F, S, A]:

    def withNaming(newNaming: FieldNaming): LiveRead[F, S, A] =
      new LiveReadImpl[A](source, decoder, expectedTable, newNaming, bufferCapacity)

    def withBufferCapacity(capacity: Int): LiveRead[F, S, A] =
      require(capacity > 0, "live buffer capacity must be positive")
      new LiveReadImpl[A](source, decoder, expectedTable, naming, capacity)

    def stream(using Streamable[S, LiveEvent[A]]): S[LiveEvent[A]] =
      val recDec = SurrealDecoder.recordDecoder[A](expectedTable)(using decoder)
      openLive[LiveEvent[A]](diff = false) {
        case LiveFrame.ResumedAfterGap(newId, cause)                                          =>
          Right(LiveEvent.ResumedAfterGap(newId, cause))
        case LiveFrame.Notification(id, "KILLED", _, _, _)                                    =>
          Right(LiveEvent.Killed(id))
        case LiveFrame.Notification(id, "ERROR", _, _, raw)                                   =>
          val serverErr = raw.field("result").map(SurrealError.parseServerError)
          val detail    = serverErr.map(_.getMessage).getOrElse("Server reported live query error")
          Left(SurrealError.LiveQueryFailed(id, detail, serverErr))
        case LiveFrame.Notification(_, action @ ("CREATE" | "UPDATE"), recSl, Some(resSl), _) =>
          decodeSlice(resSl, recDec, naming) match
            case Right(rec)                              =>
              Right(if action == "CREATE" then LiveEvent.Created(rec) else LiveEvent.Updated(rec))
            case Left(SurrealError.DecodingFailed(dErr)) =>
              val rid = recSl.flatMap(decodeTypedRecordId).orElse(extractRecordIdFromResultSlice(resSl))
              Right(LiveEvent.DecodeFailed(action, rid, dErr))
            case Left(other)                             =>
              Left(other)
        case LiveFrame.Notification(_, "DELETE", recSliceOpt, resSliceOpt, _)                 =>
          decodeDeleteEvent(recSliceOpt, resSliceOpt, recDec)
        case LiveFrame.Notification(id, action, _, _, _)                                      =>
          Left(SurrealError.ProtocolViolation(s"Unexpected live action '$action' for $id"))
      }

    def diffStream(using Streamable[S, LiveDiffEvent]): S[LiveDiffEvent] =
      openLive[LiveDiffEvent](diff = true) {
        case LiveFrame.ResumedAfterGap(newId, cause)                                                           =>
          Right(LiveDiffEvent.ResumedAfterGap(newId, cause))
        case LiveFrame.Notification(id, "KILLED", _, _, _)                                                     =>
          Right(LiveDiffEvent.Killed(id))
        case LiveFrame.Notification(id, "ERROR", _, _, raw)                                                    =>
          val serverErr = raw.field("result").map(SurrealError.parseServerError)
          val detail    = serverErr.map(_.getMessage).getOrElse("Server reported live query error")
          Left(SurrealError.LiveQueryFailed(id, detail, serverErr))
        case LiveFrame.Notification(_, action @ ("CREATE" | "UPDATE" | "DELETE"), recSliceOpt, resSliceOpt, _) =>
          val rid = recSliceOpt.flatMap(decodeAnyRecordId)
          val ops = resSliceOpt.map(decodeDiffOps).getOrElse(Vector.empty)
          action match
            case "CREATE" => Right(LiveDiffEvent.Created(rid, ops))
            case "UPDATE" => Right(LiveDiffEvent.Updated(rid, ops))
            case "DELETE" => Right(LiveDiffEvent.Deleted(rid, ops))
        case LiveFrame.Notification(id, action, _, _, _)                                                       =>
          Left(SurrealError.ProtocolViolation(s"Unexpected live diff action '$action' for $id"))
      }

    private def decodeDeleteEvent(
        recSliceOpt: Option[CborSlice],
        resSliceOpt: Option[CborSlice],
        recDec: SurrealDecoder[Record[A]],
    ): Either[SurrealError, LiveEvent.Deleted[A]] =
      resSliceOpt match
        case Some(resSlice) =>
          decodeSlice(resSlice, recDec, naming) match
            case Right(rec) => Right(LiveEvent.Deleted(rec.id, Some(rec.value)))
            case Left(_)    =>
              recSliceOpt.flatMap(decodeTypedRecordId).orElse(extractRecordIdFromResultSlice(resSlice)) match
                case Some(id) => Right(LiveEvent.Deleted(id, None))
                case None     => Left(SurrealError.ProtocolViolation("DELETE live notification missing record id"))
        case None           =>
          recSliceOpt.flatMap(decodeTypedRecordId) match
            case Some(id) => Right(LiveEvent.Deleted(id, None))
            case None     => Left(SurrealError.ProtocolViolation("DELETE live notification missing record id"))

    private def decodeTypedRecordId(slice: CborSlice): Option[RecordId[A]] =
      val reader = new CborReader(slice.bytes, slice.end, true)
      reader.seek(slice.start)
      reader.readRecordId(FieldPath.Root).toOption.map { case (t, k) => RecordId.withTableNaming[A](t, k, naming) }

    private def extractRecordIdFromResultSlice(slice: CborSlice): Option[RecordId[A]] =
      val reader = new CborReader(slice.bytes, slice.end, true)
      reader.seek(slice.start)
      reader.readMapHeader(FieldPath.Root) match
        case Left(_)      => None
        case Right(count) =>
          var remaining = count
          var found     = Option.empty[RecordId[A]]
          var done      = false
          while !done && found.isEmpty do
            if count < 0 then
              if reader.isBreak then done = true
            else if remaining <= 0 then done = true
            if !done then
              reader.readMapKey(FieldPath.Root) match
                case Left(_)      => done = true
                case Right("id")  =>
                  reader.readRecordId(FieldPath.Root.field("id")).toOption.foreach { case (t, k) =>
                    found = Some(RecordId.withTableNaming[A](t, k, naming))
                  }
                  done = true
                case Right(other) =>
                  if reader.skipValue(FieldPath.Root.field(other)).isLeft then done = true
                  else if count >= 0 then remaining -= 1
          found

    private def decodeAnyRecordId(slice: CborSlice): Option[RecordId[Any]] =
      val reader = new CborReader(slice.bytes, slice.end, true)
      reader.seek(slice.start)
      reader.readRecordId(FieldPath.Root).toOption.map { case (t, k) => RecordId[Any](t, k) }

    private def decodeDiffOps(slice: CborSlice): Vector[LiveDiffOp] =
      val reader = new CborReader(slice.bytes, slice.end, true)
      reader.seek(slice.start)
      reader.readValue(FieldPath.Root) match
        case Right(SurrealValue.Arr(items)) =>
          items.collect { case obj: SurrealValue.Obj =>
            val op   = obj.field("op").collect { case SurrealValue.Str(s) => s }.getOrElse("")
            val path = obj.field("path").collect { case SurrealValue.Str(s) => s }.getOrElse("")
            val v    = obj.field("value")
            LiveDiffOp(op, path, v)
          }
        case _                              => Vector.empty

    private def openLive[Out](diff: Boolean)(decodeFrame: LiveFrame => Either[SurrealError, Out])(using Streamable[S, Out]): S[Out] =
      final class LiveState(
          val currentId: AtomicReference[UUID],
          val queue: BoundedAsyncQueue[LiveFrame],
          val terminatedByServer: AtomicBoolean,
      )

      val subSpec: (RpcRequest, CborSlice => Either[Throwable, UUID]) =
        source match
          case LiveSource.WholeTable(table) =>
            val params =
              if diff
              then RpcParam.fromValues(Vector(SurrealValue.Table(table.name), SurrealValue.Bool(true)))
              else Vector(RpcParam.value(SurrealValue.Table(table.name)))
            (RpcRequest("live", params, sessionIdOpt), parseUuidSlice)
          case LiveSource.FilteredTable(tq) =>
            val vars                               = Vector.newBuilder[(String, RpcParam)]
            var index                              = 0
            def nextParam(v: SurrealValue): String =
              val n = s"p$index"
              index += 1
              vars += (n -> RpcParam.value(v))
              s"$$$n"
            val head                               = if diff then "LIVE SELECT DIFF FROM " else "LIVE SELECT * FROM "
            val sb                                 = new StringBuilder(head)
            sb.append(nextParam(SurrealValue.Table(tq.table.name))): Unit
            tq.predicate.foreach { p =>
              sb.append(" WHERE "): Unit
              p.renderInto(sb, naming, v => sb.append(nextParam(v)): Unit)
            }
            val builtVars                          = vars.result()
            val params                             =
              if builtVars.isEmpty
              then Vector(RpcParam.value(SurrealValue.Str(sb.result())))
              else Vector(RpcParam.value(SurrealValue.Str(sb.result())), RpcParam.vars(builtVars))
            (RpcRequest("query", params, sessionIdOpt), parseLiveQueryUuidSlice)
          case LiveSource.RawSql(sql)       =>
            val rendered = sql.render(naming)
            val params   =
              if rendered.vars.isEmpty
              then Vector(RpcParam.value(SurrealValue.Str(rendered.text)))
              else Vector(RpcParam.value(SurrealValue.Str(rendered.text)), RpcParam.vars(rendered.vars))
            (RpcRequest("query", params, sessionIdOpt), parseLiveQueryUuidSlice)

      val (subscribeReq, extractId) = subSpec

      val acquire: F[LiveState] =
        F.suspend {
          transport.beginLiveOpen()
          F.guaranteeCase(
            F.flatMap(sendRpcObserved(subscribeReq, transport.settings.requestTimeout, unsafeSql = false)) { slice =>
              extractId(slice) match
                case Left(err)     => F.raiseError(err)
                case Right(liveId) =>
                  F.delay {
                    val queue = new BoundedAsyncQueue[LiveFrame](bufferCapacity)
                    val reg   = LiveRegistration(sessionIdOpt, subscribeReq, extractId, queue)
                    transport.registerLive(liveId, reg)
                    new LiveState(new AtomicReference(liveId), queue, new AtomicBoolean(false))
                  }
            }
          )(_ => F.delay(transport.endLiveOpen()))
        }

      def release(state: LiveState, @scala.annotation.unused exit: ExitCase): F[Unit] =
        F.suspend {
          val id = state.currentId.get()
          F.flatMap(F.delay(transport.unregisterLive(id))) { _ =>
            F.flatMap(drainTransportEvents()) { _ =>
              if state.terminatedByServer.get() || transport.isClosed
              then F.unit
              else
                F.handleErrorWith(F.void(sendRpcObserved(RpcRequest("kill", Vector(RpcParam.value(SurrealValue.Uuid(id))), sessionIdOpt), 5.seconds, unsafeSql = false)))(
                  _ => F.unit
                )
            }
          }
        }

      def pull(state: LiveState): F[Option[IndexedSeq[Out]]] =
        F.flatMap(F.fromCompletableFuture(state.queue.pullBatch())) { batchOpt =>
          F.flatMap(drainTransportEvents()) { _ =>
            batchOpt match
              case None         => F.pure(None)
              case Some(frames) =>
                val out = Vector.newBuilder[Out]
                var err = Option.empty[SurrealError]
                val it  = frames.iterator
                while it.hasNext && err.isEmpty do
                  val frame = it.next()
                  frame match
                    case LiveFrame.ResumedAfterGap(newId, _)                    =>
                      state.currentId.set(newId)
                    case LiveFrame.Notification(_, "KILLED" | "ERROR", _, _, _) =>
                      state.terminatedByServer.set(true)
                    case _                                                      => ()
                  decodeFrame(frame) match
                    case Left(e)  => err = Some(e)
                    case Right(v) => out += v
                err match
                  case Some(e) => F.raiseError(e)
                  case None    => F.pure(Some(out.result()))
          }
        }

      S.unfoldChunks(acquire)(release)(pull)
    end openLive

    private def parseUuidSlice(slice: CborSlice): Either[Throwable, UUID] =
      val reader = new CborReader(slice.bytes, slice.end, true)
      reader.seek(slice.start)
      reader.readValue(FieldPath.Root) match
        case Left(err)                   => Left(SurrealError.DecodingFailed(err))
        case Right(SurrealValue.Uuid(u)) => Right(u)
        case Right(SurrealValue.Str(s))  =>
          try Right(UUID.fromString(s))
          catch case _: IllegalArgumentException => Left(SurrealError.ProtocolViolation(s"Invalid live query UUID: $s"))
        case Right(other)                =>
          Left(SurrealError.ProtocolViolation(s"Expected live UUID, got ${other.typeName}"))

    private def parseLiveQueryUuidSlice(slice: CborSlice): Either[Throwable, UUID] =
      scanStatements(slice).flatMap {
        case None        => Left(SurrealError.ProtocolViolation("LIVE SELECT returned no statements"))
        case Some(resSl) => parseUuidSlice(resSl)
      }
  end LiveReadImpl

private[surreal4s] abstract class SurrealOpsImpl[F[*], S[*]](
    private val transport: Transport,
    private val observer: Observer[F],
    private val sessionIdOpt: Option[UUID],
    private val txStateOpt: Option[TransactionState],
    private val drainTransportEvents: () => F[Unit],
)(using private val F: Effect[F], private val S: StreamBridge[F, S])
    extends SurrealOps[F, S]:

  protected def defaultNaming: FieldNaming = transport.settings.fieldNaming

  private def namingFor[A](id: RecordId[A]): FieldNaming =
    id.tableNaming.getOrElse(defaultNaming)

  private def namingForRange[A](range: RecordRange[A]): FieldNaming =
    range.tableNaming.getOrElse(defaultNaming)

  def select[A](table: Table[A]): TableRead[F, S, A] =
    new TableReadImpl[A](
      table = table,
      predicate = None,
      sorts = Vector.empty,
      limitOpt = None,
      startOpt = None,
      options = QueryOptions.default,
      naming = table.naming,
    )

  def select[A](query: TableQuery[A]): TableRead[F, S, A] =
    new TableReadImpl[A](
      table = query.table,
      predicate = query.predicate,
      sorts = Vector.empty,
      limitOpt = None,
      startOpt = None,
      options = QueryOptions.default,
      naming = query.table.naming,
    )

  def select[A](id: RecordId[A])(using dec: SurrealDecoder[A]): F[Option[Record[A]]] =
    val naming   = namingFor(id)
    val rendered = RenderedSql(
      text = "SELECT * FROM ONLY $p0",
      vars = Vector("p0" -> RpcParam.value(SurrealValue.RecordIdVal(id.table, id.key))),
      unsafe = false,
    )
    runQuerySingleOption[Record[A]](rendered, QueryOptions.default, naming)(using SurrealDecoder.recordDecoder[A](Some(id.table)))

  def select[A](range: RecordRange[A])(using dec: SurrealDecoder[A]): Read[F, S, Record[A]] =
    val naming = namingForRange(range)
    val recDec = SurrealDecoder.recordDecoder[A](Some(range.table))
    new ReadImpl[Record[A]](
      renderSql = () =>
        RenderedSql(
          text = "SELECT * FROM $p0",
          vars = Vector("p0" -> RpcParam.value(SurrealValue.RecordRangeVal(range.table, range.start, range.end))),
          unsafe = false,
        ),
      decoder = recDec,
      options = QueryOptions.default,
      naming = naming,
    )

  def select[A](path: GraphPath[A]): Read[F, S, Record[A]] =
    val recDec = SurrealDecoder.recordDecoder[A](Some(path.targetTable))(using path.codec)
    new ReadImpl[Record[A]](
      renderSql = () => path.renderSql,
      decoder = recDec,
      options = QueryOptions.default,
      naming = path.naming,
    )

  def select[EdgeIn, Data, EdgeOut, StepTo](edges: EdgePath[EdgeIn, Data, EdgeOut, StepTo]): Read[F, S, EdgeRecord[EdgeIn, Data, EdgeOut]] =
    val edgeDec = SurrealDecoder.edgeRecordDecoder[EdgeIn, Data, EdgeOut](expectedEdgeTable = Some(edges.edgeTable))(using edges.codec)
    new ReadImpl[EdgeRecord[EdgeIn, Data, EdgeOut]](
      renderSql = () => edges.renderSql,
      decoder = edgeDec,
      options = QueryOptions.default,
      naming = edges.naming,
    )

  def create[A](table: Table[A], value: A): F[Record[A]] =
    val doc      = RpcParam.raw(CborCodec.encode(value, table.naming)(using table.codec))
    val rendered = RenderedSql(
      text = "CREATE ONLY $p0 CONTENT $p1",
      vars = Vector("p0" -> RpcParam.value(SurrealValue.Table(table.name)), "p1" -> doc),
      unsafe = false,
    )
    runQuerySingleRequired[Record[A]](rendered, QueryOptions.default, table.naming)(using SurrealDecoder.recordDecoder[A](Some(table.name))(using table.codec))

  def create[A](id: RecordId[A], value: A)(using codec: SurrealCodec[A]): F[Record[A]] =
    val naming   = namingFor(id)
    val doc      = RpcParam.raw(CborCodec.encode(value, naming)(using codec))
    val rendered = RenderedSql(
      text = "CREATE ONLY $p0 CONTENT $p1",
      vars = Vector("p0" -> RpcParam.value(SurrealValue.RecordIdVal(id.table, id.key)), "p1" -> doc),
      unsafe = false,
    )
    runQuerySingleRequired[Record[A]](rendered, QueryOptions.default, naming)(using SurrealDecoder.recordDecoder[A](Some(id.table))(using codec))

  def insert[A](table: Table[A], values: Seq[A]): F[Vector[Record[A]]] =
    if values.isEmpty then F.pure(Vector.empty)
    else
      val docs     = RpcParam.array(values.toVector.map(v => RpcParam.raw(CborCodec.encode(v, table.naming)(using table.codec))))
      val rendered = RenderedSql(
        text = "INSERT INTO $p0 $p1",
        vars = Vector("p0" -> RpcParam.value(SurrealValue.Table(table.name)), "p1" -> docs),
        unsafe = false,
      )
      runQueryList[Record[A]](rendered, QueryOptions.default, table.naming)(using SurrealDecoder.recordDecoder[A](Some(table.name))(using table.codec))

  def update[A](id: RecordId[A], value: A)(using codec: SurrealCodec[A]): F[Option[Record[A]]] =
    val naming   = namingFor(id)
    val doc      = RpcParam.raw(CborCodec.encode(value, naming)(using codec))
    val rendered = RenderedSql(
      text = "UPDATE ONLY $p0 CONTENT $p1",
      vars = Vector("p0" -> RpcParam.value(SurrealValue.RecordIdVal(id.table, id.key)), "p1" -> doc),
      unsafe = false,
    )
    runQuerySingleOption[Record[A]](rendered, QueryOptions.default, naming)(using SurrealDecoder.recordDecoder[A](Some(id.table))(using codec))

  def patch[A](id: RecordId[A], update: Update[A])(using dec: SurrealDecoder[A]): F[Option[Record[A]]] =
    if update.isEmpty then select(id)
    else
      val naming   = namingFor(id)
      val vars     = Vector.newBuilder[(String, RpcParam)]
      var index    = 1
      vars += ("p0" -> RpcParam.value(SurrealValue.RecordIdVal(id.table, id.key)))
      val setSql   = update.renderSetClause(
        naming,
        v => {
          val n = s"p$index"
          index += 1
          vars += (n -> RpcParam.value(v))
          s"$$$n"
        },
      )
      val rendered = RenderedSql(s"UPDATE ONLY $$p0 SET $setSql", vars.result(), unsafe = false)
      runQuerySingleOption[Record[A]](rendered, QueryOptions.default, naming)(using SurrealDecoder.recordDecoder[A](Some(id.table)))

  def upsert[A](id: RecordId[A], value: A)(using codec: SurrealCodec[A]): F[Record[A]] =
    val naming   = namingFor(id)
    val doc      = RpcParam.raw(CborCodec.encode(value, naming)(using codec))
    val rendered = RenderedSql(
      text = "UPSERT ONLY $p0 CONTENT $p1",
      vars = Vector("p0" -> RpcParam.value(SurrealValue.RecordIdVal(id.table, id.key)), "p1" -> doc),
      unsafe = false,
    )
    runQuerySingleRequired[Record[A]](rendered, QueryOptions.default, naming)(using SurrealDecoder.recordDecoder[A](Some(id.table))(using codec))

  def delete[A](id: RecordId[A])(using dec: SurrealDecoder[A]): F[Option[Record[A]]] =
    val naming   = namingFor(id)
    val rendered = RenderedSql(
      text = "DELETE ONLY $p0 RETURN BEFORE",
      vars = Vector("p0" -> RpcParam.value(SurrealValue.RecordIdVal(id.table, id.key))),
      unsafe = false,
    )
    runQuerySingleOption[Record[A]](rendered, QueryOptions.default, naming)(using SurrealDecoder.recordDecoder[A](Some(id.table)))

  def delete[A](range: RecordRange[A])(using dec: SurrealDecoder[A]): F[Vector[Record[A]]] =
    val naming   = namingForRange(range)
    val rendered = RenderedSql(
      text = "DELETE $p0 RETURN BEFORE",
      vars = Vector("p0" -> RpcParam.value(SurrealValue.RecordRangeVal(range.table, range.start, range.end))),
      unsafe = false,
    )
    runQueryList[Record[A]](rendered, QueryOptions.default, naming)(using SurrealDecoder.recordDecoder[A](Some(range.table)))

  def deleteAll[A](table: Table[A]): F[Unit] =
    val rendered = RenderedSql(
      text = "DELETE $p0 RETURN NONE",
      vars = Vector("p0" -> RpcParam.value(SurrealValue.Table(table.name))),
      unsafe = false,
    )
    runQueryUnit(rendered, QueryOptions.default)

  def relate[From, Data, To](
      from: RecordId[From],
      edge: Edge[From, Data, To],
      to: RecordId[To],
      data: Data,
  ): F[EdgeRecord[From, Data, To]] =
    val doc      = RpcParam.raw(CborCodec.encode(data, edge.naming)(using edge.codec))
    val rendered = RenderedSql(
      text = "RELATE ONLY $p0->$p1->$p2 CONTENT $p3",
      vars = Vector(
        "p0" -> RpcParam.value(SurrealValue.RecordIdVal(from.table, from.key)),
        "p1" -> RpcParam.value(SurrealValue.Table(edge.name)),
        "p2" -> RpcParam.value(SurrealValue.RecordIdVal(to.table, to.key)),
        "p3" -> doc,
      ),
      unsafe = false,
    )
    val dec      = SurrealDecoder.edgeRecordDecoder[From, Data, To](Some(edge.name), Some(from.table), Some(to.table))(using edge.codec)
    runQuerySingleRequired[EdgeRecord[From, Data, To]](rendered, QueryOptions.default, edge.naming)(using dec)

  def relate[From, Name <: String & Singleton, To](
      from: RecordId[From],
      edge: Edge[From, Edge.Empty[Name], To],
      to: RecordId[To],
  ): F[EdgeRecord[From, Edge.Empty[Name], To]] =
    val rendered = RenderedSql(
      text = "RELATE ONLY $p0->$p1->$p2",
      vars = Vector(
        "p0" -> RpcParam.value(SurrealValue.RecordIdVal(from.table, from.key)),
        "p1" -> RpcParam.value(SurrealValue.Table(edge.name)),
        "p2" -> RpcParam.value(SurrealValue.RecordIdVal(to.table, to.key)),
      ),
      unsafe = false,
    )
    val dec      = SurrealDecoder.edgeRecordDecoder[From, Edge.Empty[Name], To](Some(edge.name), Some(from.table), Some(to.table))(using edge.codec)
    runQuerySingleRequired[EdgeRecord[From, Edge.Empty[Name], To]](rendered, QueryOptions.default, edge.naming)(using dec)

  def unrelate[From, Data, To](
      from: RecordId[From],
      edge: Edge[From, Data, To],
      to: RecordId[To],
  ): F[Unit] =
    val escapedEdge = Identifier.escape(edge.name)
    val rendered    = RenderedSql(
      text = s"DELETE $$p0->$escapedEdge WHERE out = $$p1 RETURN NONE",
      vars = Vector(
        "p0" -> RpcParam.value(SurrealValue.RecordIdVal(from.table, from.key)),
        "p1" -> RpcParam.value(SurrealValue.RecordIdVal(to.table, to.key)),
      ),
      unsafe = false,
    )
    runQueryUnit(rendered, QueryOptions.default)

  def query[A](sql: Sql)(using dec: SurrealDecoder[A]): Read[F, S, A] =
    new ReadImpl[A](
      renderSql = () => sql.render(defaultNaming),
      decoder = dec,
      options = QueryOptions.default,
      naming = defaultNaming,
    )

  def execute(sql: Sql): F[Unit] =
    F.suspend {
      val rendered = sql.render(defaultNaming)
      runQueryUnit(rendered, QueryOptions.default)
    }

  def queryRaw(sql: Sql): F[Vector[StatementResult]] =
    F.suspend {
      val rendered = sql.render(defaultNaming)
      F.flatMap(buildQueryRequest("query", rendered)) { req =>
        F.flatMap(sendRpcObserved(req, transport.settings.requestTimeout, rendered.unsafe)) { slice =>
          decodeRawStatements(slice) match
            case Left(err)  => F.raiseError(err)
            case Right(res) => F.pure(res)
        }
      }
    }

  def info[A](using dec: SurrealDecoder[A]): F[Option[A]] =
    F.flatMap(sendRpcObserved(RpcRequest("info", Vector.empty, sessionIdOpt), transport.settings.requestTimeout, unsafeSql = false)) { slice =>
      val reader = new CborReader(slice.bytes, slice.end, true)
      reader.seek(slice.start)
      if reader.isNullOrNone then F.pure(None)
      else
        dec.decode(reader, FieldPath.Root, defaultNaming) match
          case Left(err) => F.raiseError(SurrealError.DecodingFailed(err))
          case Right(v)  => F.pure(Some(v))
    }

  protected def sendRpcObserved(request: RpcRequest, timeout: FiniteDuration, unsafeSql: Boolean): F[CborSlice] =
    F.flatMap(drainTransportEvents()) { _ =>
      F.flatMap(F.monotonic) { start =>
        F.flatMap(notifyObserver(ObserverEvent.RequestSent(request.method, request.sessionId, request.txId, unsafeSql))) { _ =>
          F.handleErrorWith(
            F.flatMap(F.fromCompletableFuture(transport.sendRpc(request, timeout))) { slice =>
              F.flatMap(drainTransportEvents()) { _ =>
                F.flatMap(F.monotonic) { end =>
                  F.map(notifyObserver(ObserverEvent.RequestSucceeded(request.method, end - start, request.sessionId, request.txId)))(_ => slice)
                }
              }
            }
          ) { err =>
            F.flatMap(drainTransportEvents()) { _ =>
              F.flatMap(F.monotonic) { end =>
                F.flatMap(notifyObserver(ObserverEvent.RequestFailed(request.method, end - start, err, request.sessionId, request.txId)))(_ => F.raiseError(err))
              }
            }
          }
        }
      }
    }

  protected def notifyObserver(event: ObserverEvent): F[Unit] =
    F.handleErrorWith(observer.onEvent(event))(_ => F.unit)

  private def buildQueryRequest(method: String, rendered: RenderedSql): F[RpcRequest] =
    validateTx() match
      case Left(err)             => F.raiseError(err)
      case Right((txId, genOpt)) =>
        val params =
          if rendered.vars.isEmpty
          then Vector(RpcParam.value(SurrealValue.Str(rendered.text)))
          else Vector(RpcParam.value(SurrealValue.Str(rendered.text)), RpcParam.vars(rendered.vars))
        F.pure(RpcRequest(method, params, sessionIdOpt, txId, genOpt))

  private def validateTx(): Either[SurrealError, (Option[UUID], Option[Long])] =
    txStateOpt match
      case None     => Right((None, None))
      case Some(tx) =>
        if !tx.isActive
        then Left(SurrealError.TransactionAborted("Transaction has already been committed or canceled"))
        else if tx.sessionId != sessionIdOpt
        then Left(SurrealError.TransactionAborted("Transaction belongs to a different session"))
        else if transport.generation != tx.generation
        then Left(SurrealError.TransactionAborted(s"Connection lost during transaction (generation ${tx.generation})"))
        else Right((Some(tx.id), Some(tx.generation)))

  private def runQueryUnit(rendered: RenderedSql, options: QueryOptions): F[Unit] =
    val timeout = options.timeout.getOrElse(transport.settings.requestTimeout)
    F.flatMap(buildQueryRequest("query", rendered)) { req =>
      F.flatMap(sendRpcObserved(req, timeout, rendered.unsafe)) { slice =>
        scanStatements(slice) match
          case Left(err) => F.raiseError(err)
          case Right(_)  => F.unit
      }
    }

  private def runQueryValue[A](
      rendered: RenderedSql,
      options: QueryOptions,
      naming: FieldNaming,
  )(using dec: SurrealDecoder[A]): F[A] =
    val timeout = options.timeout.getOrElse(transport.settings.requestTimeout)
    F.flatMap(buildQueryRequest("query", rendered)) { req =>
      F.flatMap(sendRpcObserved(req, timeout, rendered.unsafe)) { slice =>
        scanStatements(slice) match
          case Left(err)              => F.raiseError(err)
          case Right(None)            =>
            dec.missingValue match
              case Some(mv) => F.pure(mv)
              case None     => F.raiseError(SurrealError.CardinalityError("1", 0))
          case Right(Some(lastSlice)) =>
            decodeSlice(lastSlice, dec, naming) match
              case Left(err) => F.raiseError(err)
              case Right(a)  => F.pure(a)
      }
    }

  private def runQuerySingleOption[A](
      rendered: RenderedSql,
      options: QueryOptions,
      naming: FieldNaming,
  )(using dec: SurrealDecoder[A]): F[Option[A]] =
    val timeout = options.timeout.getOrElse(transport.settings.requestTimeout)
    F.flatMap(buildQueryRequest("query", rendered)) { req =>
      F.flatMap(sendRpcObserved(req, timeout, rendered.unsafe)) { slice =>
        scanStatements(slice) match
          case Left(err)              => F.raiseError(err)
          case Right(None)            => F.pure(None)
          case Right(Some(lastSlice)) =>
            val reader = new CborReader(lastSlice.bytes, lastSlice.end, true)
            reader.seek(lastSlice.start)
            if reader.isNullOrNone then F.pure(None)
            else
              dec.decode(reader, FieldPath.Root, naming) match
                case Left(err) => F.raiseError(SurrealError.DecodingFailed(err))
                case Right(a)  => F.pure(Some(a))
      }
    }

  private def runQuerySingleRequired[A](
      rendered: RenderedSql,
      options: QueryOptions,
      naming: FieldNaming,
  )(using dec: SurrealDecoder[A]): F[A] =
    F.flatMap(runQuerySingleOption[A](rendered, options, naming)) {
      case Some(a) => F.pure(a)
      case None    => F.raiseError(SurrealError.CardinalityError("1", 0))
    }

  private def runQueryList[A](
      rendered: RenderedSql,
      options: QueryOptions,
      naming: FieldNaming,
  )(using dec: SurrealDecoder[A]): F[Vector[A]] =
    val timeout = options.timeout.getOrElse(transport.settings.requestTimeout)
    F.flatMap(buildQueryRequest("query", rendered)) { req =>
      F.flatMap(sendRpcObserved(req, timeout, rendered.unsafe)) { slice =>
        scanStatements(slice) match
          case Left(err)              => F.raiseError(err)
          case Right(None)            => F.pure(Vector.empty)
          case Right(Some(lastSlice)) =>
            decodeRowsSlice(lastSlice, dec, naming) match
              case Left(err)   => F.raiseError(err)
              case Right(rows) => F.pure(rows)
      }
    }

  protected def decodeSlice[A](slice: CborSlice, dec: SurrealDecoder[A], naming: FieldNaming): Either[SurrealError, A] =
    val reader = new CborReader(slice.bytes, slice.end, true)
    reader.seek(slice.start)
    dec.decode(reader, FieldPath.Root, naming).left.map(SurrealError.DecodingFailed(_))

  private def decodeRowsSlice[A](slice: CborSlice, dec: SurrealDecoder[A], naming: FieldNaming): Either[SurrealError, Vector[A]] =
    val reader = new CborReader(slice.bytes, slice.end, true)
    reader.seek(slice.start)
    if reader.isNullOrNone then Right(Vector.empty)
    else
      reader.peekByte(FieldPath.Root) match
        case Left(err)                  => Left(SurrealError.DecodingFailed(err))
        case Right(b) if (b >>> 5) == 4 =>
          SurrealDecoder.vector[A](using dec).decode(reader, FieldPath.Root, naming).left.map(SurrealError.DecodingFailed(_))
        case Right(_)                   =>
          dec.decode(reader, FieldPath.Root, naming) match
            case Left(err) => Left(SurrealError.DecodingFailed(err))
            case Right(a)  => Right(Vector(a))

  protected def scanStatements(slice: CborSlice): Either[SurrealError, Option[CborSlice]] =
    val reader = new CborReader(slice.bytes, slice.end, true)
    reader.seek(slice.start)
    reader.readArrayHeader(FieldPath.Root) match
      case Left(err)    => Left(SurrealError.ProtocolViolation(s"Expected query statement array: ${err.message}"))
      case Right(count) =>
        val failures  = Vector.newBuilder[(Int, SurrealError.ServerError)]
        var lastRes   = Option.empty[CborSlice]
        var idx       = 0
        var remaining = count
        var done      = false
        var protoErr  = Option.empty[SurrealError]
        while !done && protoErr.isEmpty do
          if count < 0 then
            if reader.isBreak then
              reader.consumeBreak(FieldPath.Root) match
                case Left(e)  => protoErr = Some(SurrealError.ProtocolViolation(e.message))
                case Right(_) => done = true
          else if remaining <= 0 then done = true
          if !done && protoErr.isEmpty then
            val stmtStart = reader.position
            parseStatementEntry(reader, slice.bytes, stmtStart) match
              case Left(err)                    => protoErr = Some(err)
              case Right((status, resSliceOpt)) =>
                if status == "ERR" then
                  val stmtEnd = reader.position
                  val errR    = new CborReader(slice.bytes, stmtEnd, true)
                  errR.seek(stmtStart)
                  errR.readValue(FieldPath.Root.index(idx)) match
                    case Right(stmtVal) => failures += (idx -> SurrealError.parseStatementError(stmtVal))
                    case Left(e)        => protoErr = Some(SurrealError.ProtocolViolation(e.message))
                else lastRes = resSliceOpt
            idx += 1
            if count >= 0
            then remaining -= 1
        protoErr match
          case Some(err) => Left(err)
          case None      =>
            val errs = failures.result()
            if errs.nonEmpty
            then Left(SurrealError.findRootCause(errs))
            else Right(lastRes)
  end scanStatements

  private def parseStatementEntry(
      reader: CborReader,
      bytes: Array[Byte],
      stmtStart: Int,
  ): Either[SurrealError, (String, Option[CborSlice])] =
    reader.seek(stmtStart)
    reader.readMapHeader(FieldPath.Root) match
      case Left(err)    => Left(SurrealError.ProtocolViolation(s"Expected statement object: ${err.message}"))
      case Right(count) =>
        var status    = ""
        var resSlice  = Option.empty[CborSlice]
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
              case Left(e)         => parseErr = Some(e.message)
              case Right("status") =>
                reader.readString(FieldPath.Root.field("status")) match
                  case Left(e)  => parseErr = Some(e.message)
                  case Right(s) => status = s
              case Right("result") =>
                val st = reader.position
                reader.skipValue(FieldPath.Root.field("result")) match
                  case Left(e)  => parseErr = Some(e.message)
                  case Right(_) => resSlice = Some(CborSlice(bytes, st, reader.position))
              case Right(other)    =>
                reader.skipValue(FieldPath.Root.field(other)) match
                  case Left(e)  => parseErr = Some(e.message)
                  case Right(_) => ()
            if count >= 0
            then remaining -= 1
        parseErr match
          case Some(msg) => Left(SurrealError.ProtocolViolation(s"Malformed statement object: $msg"))
          case None      => Right((status, resSlice))

  private def decodeRawStatements(slice: CborSlice): Either[SurrealError, Vector[StatementResult]] =
    val reader = new CborReader(slice.bytes, slice.end, true)
    reader.seek(slice.start)
    reader.readValue(FieldPath.Root) match
      case Left(err)                      => Left(SurrealError.DecodingFailed(err))
      case Right(SurrealValue.Arr(items)) =>
        Right(items.zipWithIndex.map { case (stmt, idx) =>
          val status   = stmt.field("status").collect { case SurrealValue.Str(s) => s }.getOrElse("")
          val time     = stmt.field("time").collect { case SurrealValue.Str(s) => s }.getOrElse("")
          val stmtType = stmt.field("type").collect { case SurrealValue.Str(s) => s }
          val outcome  =
            if status == "ERR"
            then Left(SurrealError.parseStatementError(stmt))
            else Right(stmt.field("result").getOrElse(SurrealValue.NoneVal))
          StatementResult(idx, time, stmtType, outcome)
        })
      case Right(other)                   =>
        Left(SurrealError.ProtocolViolation(s"Expected query array, got ${other.typeName}"))

  private final class ReadImpl[A](
      renderSql: () => RenderedSql,
      decoder: SurrealDecoder[A],
      options: QueryOptions,
      naming: FieldNaming,
  ) extends Read[F, S, A]:

    def withOptions(newOptions: QueryOptions): Read[F, S, A] =
      new ReadImpl[A](renderSql, decoder, newOptions, naming)

    def withNaming(newNaming: FieldNaming): Read[F, S, A] =
      new ReadImpl[A](renderSql, decoder, options, newNaming)

    def all: F[Vector[A]] =
      F.suspend(runQueryList[A](renderSql(), options, naming)(using decoder))

    def one: F[A] =
      F.flatMap(all) { rows =>
        if rows.size == 1
        then F.pure(rows.head)
        else F.raiseError(SurrealError.CardinalityError("1", rows.size))
      }

    def option: F[Option[A]] =
      F.flatMap(all) { rows =>
        if rows.isEmpty
        then F.pure(None)
        else if rows.size == 1
        then F.pure(Some(rows.head))
        else F.raiseError(SurrealError.CardinalityError("0 or 1", rows.size))
      }

    def first: F[Option[A]] =
      F.map(all)(_.headOption)

    def value: F[A] =
      F.suspend(runQueryValue[A](renderSql(), options, naming)(using decoder))

    def stream(using Streamable[S, A]): S[A] =
      StreamBridge.fromVector(all)

    def provisionalStream(using Streamable[S, A]): S[A] =
      final class StreamState(
          val handle: StreamHandle[QueryStreamFrame],
          var lastStatementIndex: Int = -1,
          var emittedRows: Long = 0L,
          var finishedCount: Int = 0,
          var sawEnd: Boolean = false,
          var deferredErr: Option[SurrealError.ServerError] = None,
      )

      val acquire: F[StreamState] =
        F.suspend {
          val rendered = renderSql()
          F.flatMap(buildQueryRequest("query_stream", rendered)) { req =>
            F.flatMap(notifyObserver(ObserverEvent.RequestSent(req.method, req.sessionId, req.txId, rendered.unsafe))) { _ =>
              F.map(F.fromCompletableFuture(transport.openQueryStream(req, transport.settings.streamBuffer.capacity)))(h => new StreamState(h))
            }
          }
        }

      def release(state: StreamState, @scala.annotation.unused exit: ExitCase): F[Unit] =
        F.delay {
          if !state.sawEnd
          then state.handle.cancel()
        }

      def pull(state: StreamState): F[Option[IndexedSeq[A]]] =
        if state.sawEnd then F.pure(None)
        else
          F.flatMap(F.fromCompletableFuture(state.handle.queue.pullBatch())) {
            case None         =>
              if state.sawEnd
              then F.pure(None)
              else F.raiseError(SurrealError.ProtocolViolation("query_stream ended without 'end' frame"))
            case Some(frames) =>
              processFrames(state, frames)
          }

      def processFrames(state: StreamState, frames: Vector[QueryStreamFrame]): F[Option[IndexedSeq[A]]] =
        val out = Vector.newBuilder[A]
        var err = Option.empty[SurrealError]
        val it  = frames.iterator
        while it.hasNext && err.isEmpty do
          it.next() match
            case QueryStreamFrame.Begin(_, stmts)                       =>
              state.lastStatementIndex = if stmts > 0 then stmts - 1 else 0
            case QueryStreamFrame.Rows(idx, slice)                      =>
              if state.lastStatementIndex < 0 || idx == state.lastStatementIndex then
                decodeRowsSlice(slice, decoder, naming) match
                  case Left(e)     => err = Some(e)
                  case Right(rows) =>
                    out ++= rows
                    state.emittedRows += rows.size.toLong
            case QueryStreamFrame.Value(idx, slice)                     =>
              if state.lastStatementIndex < 0 || idx == state.lastStatementIndex then
                val reader = new CborReader(slice.bytes, slice.end, true)
                reader.seek(slice.start)
                if !reader.isNullOrNone then
                  decoder.decode(reader, FieldPath.Root, naming) match
                    case Left(e)  => err = Some(SurrealError.DecodingFailed(e))
                    case Right(v) =>
                      out += v
                      state.emittedRows += 1L
            case QueryStreamFrame.Finished(_, _, _, _, Some(serverErr)) =>
              state.finishedCount += 1
              if SurrealError.isSecondary(serverErr) then
                if state.deferredErr.isEmpty
                then state.deferredErr = Some(serverErr)
              else
                err = Some(
                  if state.emittedRows > 0L
                  then SurrealError.StreamRetracted(state.emittedRows, serverErr)
                  else serverErr
                )
            case QueryStreamFrame.Finished(_, _, _, _, None)            =>
              state.finishedCount += 1
            case QueryStreamFrame.End(_, _, Some(serverErr))            =>
              state.sawEnd = true
              val chosen =
                if SurrealError.isSecondary(serverErr)
                then state.deferredErr.getOrElse(serverErr)
                else serverErr
              err = Some(
                if state.emittedRows > 0L
                then SurrealError.StreamRetracted(state.emittedRows, chosen)
                else chosen
              )
            case QueryStreamFrame.End(results, _, None)                 =>
              state.sawEnd = true
              state.deferredErr match
                case Some(deferred) =>
                  err = Some(
                    if state.emittedRows > 0L
                    then SurrealError.StreamRetracted(state.emittedRows, deferred)
                    else deferred
                  )
                case None           =>
                  if results != state.finishedCount
                  then err = Some(SurrealError.ProtocolViolation(s"query_stream end reported $results results, received ${state.finishedCount} finished frames"))
        err match
          case Some(e) => F.raiseError(e)
          case None    =>
            val chunk = out.result()
            if chunk.nonEmpty
            then F.pure(Some(chunk))
            else if state.sawEnd
            then F.pure(None)
            else pull(state)
      end processFrames

      S.unfoldChunks(acquire)(release)(pull)
    end provisionalStream
  end ReadImpl

  private final class TableReadImpl[A](
      table: Table[A],
      predicate: Option[Predicate[A]],
      sorts: Vector[Sort[A]],
      limitOpt: Option[Int],
      startOpt: Option[Int],
      options: QueryOptions,
      naming: FieldNaming,
  ) extends TableRead[F, S, A]:

    private def underlying: Read[F, S, Record[A]] =
      val recDec = SurrealDecoder.recordDecoder[A](Some(table.name))(using table.codec)
      new ReadImpl[Record[A]](() => renderTableSql(), recDec, options, naming)

    private def renderTableSql(): RenderedSql =
      val vars                               = Vector.newBuilder[(String, RpcParam)]
      var index                              = 0
      def nextParam(v: SurrealValue): String =
        val name = s"p$index"
        index += 1
        vars += (name -> RpcParam.value(v))
        s"$$$name"

      val sb = new StringBuilder("SELECT * FROM ")
      sb.append(nextParam(SurrealValue.Table(table.name))): Unit
      predicate.foreach { p =>
        sb.append(" WHERE "): Unit
        p.renderInto(sb, naming, v => sb.append(nextParam(v)): Unit)
      }
      if sorts.nonEmpty then
        sb.append(" ORDER BY "): Unit
        sb.append(sorts.map(_.render(naming)).mkString(", ")): Unit
      limitOpt.foreach { lim =>
        sb.append(" LIMIT "): Unit
        sb.append(nextParam(SurrealValue.Int64(lim.toLong))): Unit
      }
      startOpt.foreach { st =>
        sb.append(" START "): Unit
        sb.append(nextParam(SurrealValue.Int64(st.toLong))): Unit
      }
      RenderedSql(sb.result(), vars.result(), unsafe = false)

    private def renderPageSql(afterId: Option[RecordId[A]], pageLimit: Int): RenderedSql =
      val vars                               = Vector.newBuilder[(String, RpcParam)]
      var index                              = 0
      def nextParam(v: SurrealValue): String =
        val name = s"p$index"
        index += 1
        vars += (name -> RpcParam.value(v))
        s"$$$name"

      val sb = new StringBuilder("SELECT * FROM ")
      sb.append(nextParam(SurrealValue.Table(table.name))): Unit
      (afterId, predicate) match
        case (Some(prev), Some(pred)) =>
          sb.append(" WHERE id > "): Unit
          sb.append(nextParam(SurrealValue.RecordIdVal(prev.table, prev.key))): Unit
          sb.append(" AND ("): Unit
          pred.renderInto(sb, naming, v => sb.append(nextParam(v)): Unit)
          sb.append(')'): Unit
        case (Some(prev), None)       =>
          sb.append(" WHERE id > "): Unit
          sb.append(nextParam(SurrealValue.RecordIdVal(prev.table, prev.key))): Unit
        case (None, Some(pred))       =>
          sb.append(" WHERE "): Unit
          pred.renderInto(sb, naming, v => sb.append(nextParam(v)): Unit)
        case (None, None)             =>
          ()
      sb.append(" ORDER BY id ASC LIMIT "): Unit
      sb.append(nextParam(SurrealValue.Int64(pageLimit.toLong))): Unit
      RenderedSql(sb.result(), vars.result(), unsafe = false)

    def filter(next: Predicate[A]): TableRead[F, S, A] =
      val combined = predicate.map(_ && next).getOrElse(next)
      new TableReadImpl[A](table, Some(combined), sorts, limitOpt, startOpt, options, naming)

    def orderBy(sort: Sort[A], more: Sort[A]*): TableRead[F, S, A] =
      new TableReadImpl[A](table, predicate, sorts ++ (sort +: more), limitOpt, startOpt, options, naming)

    def limit(count: Int): TableRead[F, S, A] =
      require(count >= 0, "limit must be non-negative")
      new TableReadImpl[A](table, predicate, sorts, Some(count), startOpt, options, naming)

    def start(offset: Int): TableRead[F, S, A] =
      require(offset >= 0, "start offset must be non-negative")
      new TableReadImpl[A](table, predicate, sorts, limitOpt, Some(offset), options, naming)

    def pagedStream(pageSize: Int = 1000)(using Streamable[S, Record[A]]): S[Record[A]] =
      require(pageSize > 0, "pagedStream pageSize must be positive")
      require(sorts.isEmpty, "pagedStream orders by id ASC and cannot be combined with custom orderBy")
      require(startOpt.isEmpty, "pagedStream uses keyset pagination and cannot be combined with start")

      final class PageState(
          var lastId: Option[RecordId[A]] = None,
          var remaining: Option[Int] = limitOpt,
          var exhausted: Boolean = false,
      )

      val recDec = SurrealDecoder.recordDecoder[A](Some(table.name))(using table.codec)

      def pull(state: PageState): F[Option[IndexedSeq[Record[A]]]] =
        F.suspend {
          val fetchSize = state.remaining.map(r => math.min(pageSize, r)).getOrElse(pageSize)
          if state.exhausted || fetchSize <= 0 then F.pure(None)
          else
            val rendered = renderPageSql(state.lastId, fetchSize)
            F.map(runQueryList[Record[A]](rendered, options, naming)(using recDec)) { rows =>
              if rows.isEmpty then
                state.exhausted = true
                None
              else
                state.lastId = Some(rows.last.id)
                state.remaining = state.remaining.map(_ - rows.size)
                if rows.size < fetchSize || state.remaining.exists(_ <= 0)
                then state.exhausted = true
                Some(rows)
            }
        }

      S.unfoldChunks(F.delay(new PageState()))((_, _) => F.unit)(pull)
    end pagedStream

    override def withOptions(newOptions: QueryOptions): TableRead[F, S, A] =
      new TableReadImpl[A](table, predicate, sorts, limitOpt, startOpt, newOptions, naming)

    override def withNaming(newNaming: FieldNaming): TableRead[F, S, A] =
      new TableReadImpl[A](table, predicate, sorts, limitOpt, startOpt, options, newNaming)

    def all: F[Vector[Record[A]]]                                       = underlying.all
    def one: F[Record[A]]                                               = underlying.one
    def option: F[Option[Record[A]]]                                    = underlying.option
    def first: F[Option[Record[A]]]                                     = underlying.first
    def value: F[Record[A]]                                             = underlying.value
    def stream(using Streamable[S, Record[A]]): S[Record[A]]            = underlying.stream
    def provisionalStream(using Streamable[S, Record[A]]): S[Record[A]] = underlying.provisionalStream
  end TableReadImpl
