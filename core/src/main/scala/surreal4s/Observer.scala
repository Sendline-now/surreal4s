package surreal4s

import java.util.UUID

import scala.concurrent.duration.FiniteDuration

enum ObserverEvent:
  case Connected(generation: Long, serverVersion: String)
  case Disconnected(generation: Long, reason: String)
  case Reconnecting(attempt: Int, delay: FiniteDuration)
  case RequestSent(method: String, sessionId: Option[UUID], txId: Option[UUID], unsafeSql: Boolean)
  case RequestSucceeded(method: String, duration: FiniteDuration, sessionId: Option[UUID], txId: Option[UUID])
  case RequestFailed(method: String, duration: FiniteDuration, error: Throwable, sessionId: Option[UUID], txId: Option[UUID])
  case LiveGap(liveQueryId: UUID, newLiveQueryId: UUID)
  case TokenRefreshed(sessionId: Option[UUID])

trait Observer[F[*]]:
  def onEvent(event: ObserverEvent): F[Unit]

object Observer:
  def noop[F[*]](using F: Effect[F]): Observer[F] =
    new Observer[F]:
      def onEvent(event: ObserverEvent): F[Unit] = F.unit
