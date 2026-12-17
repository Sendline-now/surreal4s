package surreal4s.internal

import java.util.UUID
import java.util.concurrent.CompletableFuture

import scala.concurrent.duration.FiniteDuration

import surreal4s.*
import surreal4s.codec.{CborCodec, CborWriter}

private[surreal4s] final case class CborSlice(
    bytes: Array[Byte],
    start: Int,
    end: Int,
)

private[surreal4s] enum RpcParam:
  case Value(value: SurrealValue)
  case RawCbor(bytes: Array[Byte])
  case VarsMap(entries: Vector[(String, RpcParam)])
  case RawArray(items: Vector[RpcParam])

  def writeTo(writer: CborWriter): Unit =
    this match
      case Value(v)        => writer.writeValue(v)
      case RawCbor(bytes)  => writer.writeRawCbor(bytes)
      case VarsMap(fields) =>
        writer.writeMapHeader(fields.size)
        fields.foreach { case (k, v) =>
          writer.writeText(k)
          v.writeTo(writer)
        }
      case RawArray(items) =>
        writer.writeArrayHeader(items.size)
        items.foreach(_.writeTo(writer))

  def toSurrealValue: SurrealValue =
    this match
      case Value(v)        => v
      case RawCbor(bytes)  =>
        CborCodec.decodeValue(bytes).getOrElse(SurrealValue.NoneVal)
      case VarsMap(fields) =>
        SurrealValue.Obj(fields.map { case (k, v) => k -> v.toSurrealValue })
      case RawArray(items) =>
        SurrealValue.Arr(items.map(_.toSurrealValue))

object RpcParam:
  def value(v: SurrealValue): RpcParam                           = Value(v)
  def raw(bytes: Array[Byte]): RpcParam                          = RawCbor(bytes)
  def vars(entries: Vector[(String, RpcParam)]): RpcParam        = VarsMap(entries)
  def array(items: Vector[RpcParam]): RpcParam                   = RawArray(items)
  def fromValues(values: Vector[SurrealValue]): Vector[RpcParam] = values.map(Value(_))

private[surreal4s] final case class RpcRequest(
    method: String,
    params: Vector[RpcParam] = Vector.empty,
    sessionId: Option[UUID] = None,
    txId: Option[UUID] = None,
    expectedGeneration: Option[Long] = None,
)

private[surreal4s] enum QueryStreamFrame:
  case Begin(version: Int, statements: Int)
  case Rows(index: Int, slice: CborSlice)
  case Value(index: Int, slice: CborSlice)
  case Finished(index: Int, time: String, stmtType: Option[String], single: Boolean, error: Option[SurrealError.ServerError])
  case End(results: Int, time: String, error: Option[SurrealError.ServerError])

private[surreal4s] enum LiveFrame:
  case Notification(liveId: UUID, action: String, record: Option[CborSlice], result: Option[CborSlice], raw: SurrealValue)
  case ResumedAfterGap(newLiveId: UUID, cause: Throwable)

private[surreal4s] final case class LiveRegistration(
    sessionId: Option[UUID],
    subscribeRequest: RpcRequest,
    extractLiveId: CborSlice => Either[Throwable, UUID],
    queue: BoundedAsyncQueue[LiveFrame],
)

private[surreal4s] final case class SessionSnapshot(
    sessionId: UUID,
    namespace: Option[String] = None,
    database: Option[String] = None,
    auth: Auth = Auth.None,
    tokens: Option[Tokens] = None,
    variables: Map[String, RpcParam] = Map.empty,
)

private[surreal4s] final case class StreamHandle[A](
    requestId: Long,
    generation: Long,
    queue: BoundedAsyncQueue[A],
    cancelFn: () => Unit,
):
  def cancel(): Unit = cancelFn()

private[surreal4s] trait Transport:
  def settings: ClientSettings
  def generation: Long
  def serverVersion: ServerVersion
  def isClosed: Boolean

  def sendRpc(request: RpcRequest, timeout: FiniteDuration): CompletableFuture[CborSlice]

  def openQueryStream(
      request: RpcRequest,
      bufferCapacity: Int,
  ): CompletableFuture[StreamHandle[QueryStreamFrame]]

  def beginLiveOpen(): Unit
  def endLiveOpen(): Unit

  def registerLive(
      liveId: UUID,
      registration: LiveRegistration,
  ): Unit

  def unregisterLive(liveId: UUID): Unit

  def registerSession(snapshot: SessionSnapshot): Unit
  def updateSession(sessionId: UUID)(f: SessionSnapshot => SessionSnapshot): Unit
  def unregisterSession(sessionId: UUID): Unit

  def close(): CompletableFuture[Unit]
