package surreal4s

import java.util.{Arrays, UUID}

import scala.compiletime.asMatchable

sealed trait SurrealValue:
  def typeName: String =
    this match
      case SurrealValue.NoneVal           => "none"
      case SurrealValue.NullVal           => "null"
      case _: SurrealValue.Bool           => "bool"
      case _: SurrealValue.Int64          => "int"
      case _: SurrealValue.Float64        => "float"
      case _: SurrealValue.I8             => "i8"
      case _: SurrealValue.U8             => "u8"
      case _: SurrealValue.I16            => "i16"
      case _: SurrealValue.U16            => "u16"
      case _: SurrealValue.I32            => "i32"
      case _: SurrealValue.U32            => "u32"
      case _: SurrealValue.U64            => "u64"
      case _: SurrealValue.F16            => "f16"
      case _: SurrealValue.F32            => "f32"
      case _: SurrealValue.Decimal        => "decimal"
      case _: SurrealValue.BigDecimalVal  => "bigdecimal"
      case _: SurrealValue.Str            => "string"
      case _: SurrealValue.Bytes          => "bytes"
      case _: SurrealValue.Datetime       => "datetime"
      case _: SurrealValue.Duration       => "duration"
      case _: SurrealValue.PlainDate      => "date"
      case _: SurrealValue.PlainTime      => "time"
      case _: SurrealValue.Timestamp      => "timestamp"
      case _: SurrealValue.Interval       => "interval"
      case _: SurrealValue.Uuid           => "uuid"
      case _: SurrealValue.Table          => "table"
      case _: SurrealValue.RecordIdVal    => "record"
      case _: SurrealValue.RecordRangeVal => "record"
      case _: SurrealValue.Range          => "range"
      case _: SurrealValue.File           => "file"
      case _: SurrealValue.SetVal         => "set"
      case _: SurrealValue.Geom           => "geometry"
      case _: SurrealValue.Regex          => "regex"
      case _: SurrealValue.Arr            => "array"
      case _: SurrealValue.Obj            => "object"

  def field(name: String): Option[SurrealValue] =
    this match
      case SurrealValue.Obj(fields) => fields.collectFirst { case (k, v) if k == name => v }
      case _                        => None

object SurrealValue:
  case object NoneVal                                      extends SurrealValue
  case object NullVal                                      extends SurrealValue
  final case class Bool(value: Boolean)                    extends SurrealValue
  final case class Int64(value: Long)                      extends SurrealValue
  final case class Float64(value: Double)                  extends SurrealValue
  final case class I8(value: Byte)                         extends SurrealValue
  final case class U8(value: surreal4s.U8)                 extends SurrealValue
  final case class I16(value: Short)                       extends SurrealValue
  final case class U16(value: surreal4s.U16)               extends SurrealValue
  final case class I32(value: Int)                         extends SurrealValue
  final case class U32(value: surreal4s.U32)               extends SurrealValue
  final case class U64(value: surreal4s.U64)               extends SurrealValue
  final case class F16(value: surreal4s.F16)               extends SurrealValue
  final case class F32(value: Float)                       extends SurrealValue
  final case class Decimal(value: SurrealDecimal)          extends SurrealValue
  final case class BigDecimalVal(value: SurrealBigDecimal) extends SurrealValue
  final case class Str(value: String)                      extends SurrealValue
  final case class Bytes(value: Array[Byte])               extends SurrealValue:
    override def equals(other: Any): Boolean =
      other.asMatchable match
        case that: Bytes => Arrays.equals(this.value, that.value)
        case _           => false

    override def hashCode(): Int =
      Arrays.hashCode(value)

  final case class Datetime(seconds: Long, nanos: Int)                                           extends SurrealValue
  final case class Duration(value: SurrealDuration)                                              extends SurrealValue
  final case class PlainDate(value: SurrealDate)                                                 extends SurrealValue
  final case class PlainTime(value: SurrealTime)                                                 extends SurrealValue
  final case class Timestamp(value: SurrealTimestamp)                                            extends SurrealValue
  final case class Interval(value: SurrealInterval)                                              extends SurrealValue
  final case class Uuid(value: UUID)                                                             extends SurrealValue
  final case class Table(name: String)                                                           extends SurrealValue
  final case class RecordIdVal(table: String, key: RecordKey)                                    extends SurrealValue
  final case class RecordRangeVal(table: String, start: Bound[RecordKey], end: Bound[RecordKey]) extends SurrealValue
  final case class Range(start: Bound[SurrealValue], end: Bound[SurrealValue])                   extends SurrealValue
  final case class File(value: FileRef)                                                          extends SurrealValue
  final case class SetVal(elements: Vector[SurrealValue])                                        extends SurrealValue
  final case class Geom(value: Geometry)                                                         extends SurrealValue
  final case class Regex(value: SurrealRegex)                                                    extends SurrealValue
  final case class Arr(elements: Vector[SurrealValue])                                           extends SurrealValue
  final case class Obj(fields: Vector[(String, SurrealValue)])                                   extends SurrealValue

  def obj(fields: (String, SurrealValue)*): SurrealValue = Obj(fields.toVector)
  def arr(elements: SurrealValue*): SurrealValue         = Arr(elements.toVector)
