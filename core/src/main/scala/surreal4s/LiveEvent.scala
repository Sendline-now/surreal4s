package surreal4s

import java.util.UUID

import surreal4s.codec.{DecodingError, FieldNaming}

enum LiveEvent[A]:
  case Created(record: Record[A])
  case Updated(record: Record[A])
  case Deleted(id: RecordId[A], previous: Option[A])
  case DecodeFailed(action: String, recordId: Option[RecordId[A]], error: DecodingError)
  case ResumedAfterGap(liveQueryId: UUID, cause: Throwable)
  case Killed(liveQueryId: UUID)

final case class LiveDiffOp(
    op: String,
    path: String,
    value: Option[SurrealValue],
)

enum LiveDiffEvent:
  case Created(record: Option[RecordId[Any]], ops: Vector[LiveDiffOp])
  case Updated(record: Option[RecordId[Any]], ops: Vector[LiveDiffOp])
  case Deleted(record: Option[RecordId[Any]], ops: Vector[LiveDiffOp])
  case ResumedAfterGap(liveQueryId: UUID, cause: Throwable)
  case Killed(liveQueryId: UUID)

trait LiveRead[F[*], S[*], A]:
  def withNaming(naming: FieldNaming): LiveRead[F, S, A]
  def withBufferCapacity(capacity: Int): LiveRead[F, S, A]
  def stream(using Streamable[S, LiveEvent[A]]): S[LiveEvent[A]]
  def diffStream(using Streamable[S, LiveDiffEvent]): S[LiveDiffEvent]
