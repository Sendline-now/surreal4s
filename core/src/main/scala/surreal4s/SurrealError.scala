package surreal4s

import java.util.UUID

import scala.concurrent.duration.FiniteDuration

import surreal4s.codec.DecodingError

final case class ServerErrorDetails(
    kind: String,
    detailKind: Option[String],
    detailSubKind: Option[String],
    code: Option[Long],
    serverMessage: String,
    serverCause: Option[ServerErrorDetails],
):
  def summary: String =
    val parts    = Vector(Some(kind), detailKind, detailSubKind).flatten.filter(_.nonEmpty).mkString("/")
    val codePart = code.map(c => s" ($c)").getOrElse("")
    if serverMessage.isEmpty
    then s"$parts$codePart"
    else s"$parts$codePart: $serverMessage"

sealed abstract class SurrealError(message: String, cause: Throwable = null) extends RuntimeException(message, cause)

object SurrealError:

  sealed abstract class ServerError(val details: ServerErrorDetails, message: String) extends SurrealError(message):
    def kind: String               = details.kind
    def detailKind: Option[String] = details.detailKind
    def code: Option[Long]         = details.code

  final case class TransactionConflict(override val details: ServerErrorDetails) extends ServerError(details, details.summary)

  final case class QueryTimedOut(override val details: ServerErrorDetails) extends ServerError(details, details.summary)

  final case class QueryCancelled(override val details: ServerErrorDetails) extends ServerError(details, details.summary)

  final case class QueryNotExecuted(override val details: ServerErrorDetails) extends ServerError(details, details.summary)

  final case class StatementFailed(rootCause: ServerError, failures: Vector[(Int, ServerError)])
      extends ServerError(rootCause.details, s"Statement failed (${failures.size} error(s)): ${rootCause.getMessage}")

  final case class TokenExpired(override val details: ServerErrorDetails) extends ServerError(details, details.summary)

  final case class SessionExpired(override val details: ServerErrorDetails) extends ServerError(details, details.summary)

  final case class AuthenticationFailed(override val details: ServerErrorDetails) extends ServerError(details, details.summary)

  final case class PermissionDenied(override val details: ServerErrorDetails) extends ServerError(details, details.summary)

  final case class NotFound(override val details: ServerErrorDetails) extends ServerError(details, details.summary)

  final case class AlreadyExists(override val details: ServerErrorDetails) extends ServerError(details, details.summary)

  final case class ValidationFailed(override val details: ServerErrorDetails) extends ServerError(details, details.summary)

  final case class ConfigurationError(override val details: ServerErrorDetails) extends ServerError(details, details.summary)

  final case class Thrown(override val details: ServerErrorDetails) extends ServerError(details, details.summary)

  final case class SerializationError(override val details: ServerErrorDetails) extends ServerError(details, details.summary)

  final case class ServerInternal(override val details: ServerErrorDetails) extends ServerError(details, details.summary)

  final case class ConnectionFailed(detail: String, cause: Throwable = null) extends SurrealError(s"Connection failed: $detail", cause)

  final case class UnsupportedServerVersion(version: String) extends SurrealError(s"Unsupported SurrealDB server version '$version'; surreal4s requires SurrealDB 4.x")

  final case class UnsupportedSubprotocol(negotiated: String)
      extends SurrealError(s"Server did not negotiate required WebSocket subprotocol 'cbor.2' (got '$negotiated')")

  final case class NotSent(detail: String, cause: Throwable = null) extends SurrealError(s"Request not sent: $detail", cause)

  final case class OutcomeUnknown(detail: String, cause: Throwable = null) extends SurrealError(s"Request outcome unknown after send: $detail", cause)

  final case class RequestTimedOut(method: String, timeout: FiniteDuration)
      extends SurrealError(s"Request '$method' timed out after $timeout; the server may still complete it")

  final case class TransactionAborted(detail: String, cause: Throwable = null) extends SurrealError(s"Transaction aborted: $detail", cause)

  final case class MessageTooLarge(receivedBytes: Long, maxMessageBytes: Int)
      extends SurrealError(s"Inbound message ($receivedBytes bytes) exceeded maxMessageBytes ($maxMessageBytes)")

  final case class ProtocolViolation(detail: String) extends SurrealError(s"Protocol violation: $detail")

  final case class StreamRetracted(emittedRows: Long, serverError: ServerError)
      extends SurrealError(s"Provisional query stream retracted after $emittedRows rows: ${serverError.getMessage}", serverError)

  final case class SlowConsumer(capacity: Int) extends SurrealError(s"Stream consumer fell behind bounded buffer capacity ($capacity)")

  final case class LiveQueryFailed(liveQueryId: UUID, detail: String, serverError: Option[ServerError] = None)
      extends SurrealError(s"Live query $liveQueryId failed: $detail", serverError.orNull)

  final case class DecodingFailed(error: DecodingError) extends SurrealError(error.message)

  final case class CardinalityError(expected: String, actualCount: Int) extends SurrealError(s"Expected $expected row(s), got $actualCount")

  val MaxCauseDepth: Int = 16

  def parseServerError(value: SurrealValue): ServerError =
    val details = parseDetails(value, 0)
    classify(details)

  def parseStatementError(stmt: SurrealValue): ServerError =
    val message = stmt.field("result") match
      case Some(SurrealValue.Str(s)) => s
      case _                         => ""
    val base    = parseDetailsWithFallbackMessage(stmt, message, 0)
    classify(base)

  def findRootCause(failures: Vector[(Int, ServerError)]): ServerError =
    val primary = failures.collectFirst {
      case (_, err) if !isSecondary(err) => err
    }
    val chosen  = primary.getOrElse(failures.head._2)
    if failures.size == 1
    then chosen
    else StatementFailed(chosen, failures)

  private[surreal4s] def isSecondary(err: ServerError): Boolean =
    err match
      case _: QueryNotExecuted | _: QueryCancelled => true
      case _                                       => false

  private def parseDetails(value: SurrealValue, depth: Int): ServerErrorDetails =
    value match
      case SurrealValue.Str(s) =>
        ServerErrorDetails("Internal", None, None, None, s, None)
      case _                   =>
        val msg = value.field("message") match
          case Some(SurrealValue.Str(s)) => s
          case _                         => ""
        parseDetailsWithFallbackMessage(value, msg, depth)

  private def parseDetailsWithFallbackMessage(value: SurrealValue, message: String, depth: Int): ServerErrorDetails =
    val kind          = value.field("kind") match
      case Some(SurrealValue.Str(s)) => s
      case _                         => ""
    val code          = value.field("code") match
      case Some(SurrealValue.Int64(n)) => Some(n)
      case Some(SurrealValue.I32(n))   => Some(n.toLong)
      case _                           => None
    val detailsObj    = value.field("details")
    val detailKind    = detailsObj.flatMap(_.field("kind")).collect { case SurrealValue.Str(s) => s }
    val detailSubKind = detailsObj
      .flatMap(_.field("details"))
      .flatMap(_.field("kind"))
      .collect { case SurrealValue.Str(s) => s }
    val cause         =
      if depth >= MaxCauseDepth then None
      else
        value.field("cause") match
          case Some(obj: SurrealValue.Obj) => Some(parseDetails(obj, depth + 1))
          case _                           => None
    ServerErrorDetails(kind, detailKind, detailSubKind, code, message, cause)
  end parseDetailsWithFallbackMessage

  def classify(details: ServerErrorDetails): ServerError =
    details.kind match
      case "Query"         =>
        details.detailKind match
          case Some("TransactionConflict") => TransactionConflict(details)
          case Some("TimedOut")            => QueryTimedOut(details)
          case Some("Cancelled")           => QueryCancelled(details)
          case Some("NotExecuted")         => QueryNotExecuted(details)
          case _                           => ServerInternal(details)
      case "NotAllowed"    =>
        details.detailKind match
          case Some("Auth") =>
            details.detailSubKind match
              case Some("TokenExpired")   => TokenExpired(details)
              case Some("SessionExpired") => SessionExpired(details)
              case _                      => AuthenticationFailed(details)
          case _            => PermissionDenied(details)
      case "NotFound"      => NotFound(details)
      case "AlreadyExists" => AlreadyExists(details)
      case "Validation"    => ValidationFailed(details)
      case "Configuration" => ConfigurationError(details)
      case "Thrown"        => Thrown(details)
      case "Serialization" => SerializationError(details)
      case "Context"       =>
        details.serverCause match
          case Some(inner) => classify(inner)
          case None        => ServerInternal(details)
      case ""              =>
        details.code match
          case Some(-32009L)                                                 => TransactionConflict(details)
          case Some(-32004L)                                                 => QueryTimedOut(details)
          case Some(-32005L)                                                 => QueryCancelled(details)
          case Some(-32003L)                                                 => QueryNotExecuted(details)
          case Some(-32002L)                                                 => AuthenticationFailed(details)
          case Some(-32006L)                                                 => Thrown(details)
          case Some(-32007L) | Some(-32008L)                                 => SerializationError(details)
          case Some(-32700L) | Some(-32600L) | Some(-32603L)                 => ValidationFailed(details)
          case Some(-32601L)                                                 => NotFound(details)
          case Some(-32602L)                                                 => PermissionDenied(details)
          case Some(-32604L) | Some(-32605L) | Some(-32606L) | Some(-32607L) => ConfigurationError(details)
          case _                                                             => ServerInternal(details)
      case _               =>
        ServerInternal(details)
  end classify
