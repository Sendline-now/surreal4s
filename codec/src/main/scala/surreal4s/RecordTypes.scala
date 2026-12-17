package surreal4s

import java.util.UUID

import scala.annotation.targetName
import scala.compiletime.asMatchable

import surreal4s.codec.FieldNaming

sealed trait RecordKey:
  def toSurrealValue: SurrealValue =
    this match
      case RecordKey.Str(v)      => SurrealValue.Str(v)
      case RecordKey.Int64(v)    => SurrealValue.Int64(v)
      case RecordKey.Uuid(v)     => SurrealValue.Uuid(v)
      case RecordKey.Arr(els)    => SurrealValue.Arr(els)
      case RecordKey.Obj(fields) => SurrealValue.Obj(fields)

object RecordKey:
  final case class Str(value: String)                          extends RecordKey
  final case class Int64(value: Long)                          extends RecordKey
  final case class Uuid(value: UUID)                           extends RecordKey
  final case class Arr(elements: Vector[SurrealValue])         extends RecordKey
  final case class Obj(fields: Vector[(String, SurrealValue)]) extends RecordKey:
    private lazy val normalized: Map[String, SurrealValue] = fields.toMap

    override def equals(other: Any): Boolean =
      other.asMatchable match
        case that: Obj =>
          this.fields.size == that.fields.size &&
          this.normalized == that.normalized
        case _         => false

    override def hashCode(): Int =
      normalized.hashCode()

  def from(value: String): RecordKey = Str(value)
  def from(value: Long): RecordKey   = Int64(value)
  def from(value: Int): RecordKey    = Int64(value.toLong)
  def from(value: UUID): RecordKey   = Uuid(value)

  def fromSurrealValue(value: SurrealValue): Either[String, RecordKey] =
    value match
      case SurrealValue.Str(s)      => Right(Str(s))
      case SurrealValue.Int64(n)    => Right(Int64(n))
      case SurrealValue.I8(n)       => Right(Int64(n.toLong))
      case SurrealValue.U8(n)       => Right(Int64(n.value.toLong))
      case SurrealValue.I16(n)      => Right(Int64(n.toLong))
      case SurrealValue.U16(n)      => Right(Int64(n.value.toLong))
      case SurrealValue.I32(n)      => Right(Int64(n.toLong))
      case SurrealValue.U32(n)      => Right(Int64(n.value))
      case SurrealValue.U64(n)      =>
        if n.value <= Long.MaxValue
        then Right(Int64(n.value.toLong))
        else Left(s"RecordId u64 key exceeds i64::MAX: ${n.value}")
      case SurrealValue.Uuid(u)     => Right(Uuid(u))
      case SurrealValue.Arr(els)    => Right(Arr(els))
      case SurrealValue.Obj(fields) => Right(Obj(fields))
      case other                    =>
        Left(s"Invalid RecordId key type: ${other.typeName}")

  def boundFromValue(bound: Bound[SurrealValue]): Either[String, Bound[RecordKey]] =
    bound match
      case Bound.Unbounded   => Right(Bound.Unbounded)
      case Bound.Included(v) => fromSurrealValue(v).map(Bound.Included(_))
      case Bound.Excluded(v) => fromSurrealValue(v).map(Bound.Excluded(_))

  def boundToValue(bound: Bound[RecordKey]): Bound[SurrealValue] =
    bound match
      case Bound.Unbounded   => Bound.Unbounded
      case Bound.Included(k) => Bound.Included(k.toSurrealValue)
      case Bound.Excluded(k) => Bound.Excluded(k.toSurrealValue)

@annotation.implicitNotFound("cannot traverse from RecordId[${A}] via ${Step}; expected an Edge or EdgeStep starting at ${A}")
trait RecordArrow[A, -Step]:
  type Out
  def apply(id: RecordId[A], step: Step): Out

object RecordArrow:
  type Aux[A, -Step, O] = RecordArrow[A, Step] { type Out = O }

final case class RecordId[A](table: String, key: RecordKey)(private[surreal4s] val tableNaming: Option[FieldNaming] = None):
  def untyped: RecordId[Any] = new RecordId[Any](table, key)(tableNaming)

  def withNaming(naming: FieldNaming): RecordId[A] = new RecordId[A](table, key)(Some(naming))

  @targetName("traverseEdge")
  def ->[Step](step: Step)(using arrow: RecordArrow[A, Step]): arrow.Out = arrow(this, step)

object RecordId:
  def apply[A](table: String, key: RecordKey): RecordId[A] = new RecordId[A](table, key)(None)
  def apply[A](table: String, key: String): RecordId[A]    = new RecordId[A](table, RecordKey.Str(key))(None)
  def apply[A](table: String, key: Long): RecordId[A]      = new RecordId[A](table, RecordKey.Int64(key))(None)
  def apply[A](table: String, key: Int): RecordId[A]       = new RecordId[A](table, RecordKey.Int64(key.toLong))(None)
  def apply[A](table: String, key: UUID): RecordId[A]      = new RecordId[A](table, RecordKey.Uuid(key))(None)

  private[surreal4s] def withTableNaming[A](table: String, key: RecordKey, naming: FieldNaming): RecordId[A] =
    new RecordId[A](table, key)(Some(naming))

final case class RecordRange[A](
    table: String,
    start: Bound[RecordKey],
    end: Bound[RecordKey],
)(private[surreal4s] val tableNaming: Option[FieldNaming] = None):
  def withNaming(naming: FieldNaming): RecordRange[A] = new RecordRange[A](table, start, end)(Some(naming))

object RecordRange:
  def apply[A](table: String, start: Bound[RecordKey], end: Bound[RecordKey]): RecordRange[A] =
    new RecordRange[A](table, start, end)(None)

  private[surreal4s] def withTableNaming[A](
      table: String,
      start: Bound[RecordKey],
      end: Bound[RecordKey],
      naming: FieldNaming,
  ): RecordRange[A] =
    new RecordRange[A](table, start, end)(Some(naming))

final case class Record[A](id: RecordId[A], value: A)

final case class EdgeRecord[From, Data, To](
    id: RecordId[Data],
    in: RecordId[From],
    out: RecordId[To],
    value: Data,
)
