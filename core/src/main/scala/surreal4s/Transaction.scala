package surreal4s

import java.util.UUID

import scala.concurrent.duration.FiniteDuration

enum Isolation:
  case Snapshot
  case Serializable

  private[surreal4s] def wireValue: String =
    this match
      case Snapshot     => "snapshot"
      case Serializable => "serializable"

final case class ReadOnlyOptions(
    maxStaleness: Option[FiniteDuration] = None,
    strict: Boolean = false,
)

final case class TransactionOptions(
    isolation: Option[Isolation] = None,
    readOnly: Option[ReadOnlyOptions] = None,
    retryPolicy: RetryPolicy = RetryPolicy.none,
):
  def withIsolation(level: Isolation): TransactionOptions                            = copy(isolation = Some(level))
  def withReadOnly(options: ReadOnlyOptions = ReadOnlyOptions()): TransactionOptions = copy(readOnly = Some(options))
  def withRetryPolicy(policy: RetryPolicy): TransactionOptions                       = copy(retryPolicy = policy)

object TransactionOptions:
  val default: TransactionOptions = TransactionOptions()

trait SurrealTransaction[F[*], S[*]] extends SurrealOps[F, S]:
  def id: UUID
  def isActive: Boolean
