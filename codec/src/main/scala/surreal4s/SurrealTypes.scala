package surreal4s

import java.math.BigInteger
import java.time.{LocalDate, LocalDateTime, LocalTime, ZoneOffset}

import scala.concurrent.duration.{FiniteDuration, NANOSECONDS}

import surreal4s.codec.internal.CborValidation

opaque type U8 = Int

object U8:
  val MinValue: U8 = 0
  val MaxValue: U8 = 255

  def from(value: Int): Either[String, U8] =
    if value >= 0 && value <= 255
    then Right(value)
    else Left(s"U8 value out of range [0, 255]: $value")

  def unsafe(value: Int): U8 =
    from(value).fold(msg => throw new IllegalArgumentException(msg), identity)

  extension (self: U8) inline def value: Int = self

opaque type U16 = Int

object U16:
  val MinValue: U16 = 0
  val MaxValue: U16 = 65535

  def from(value: Int): Either[String, U16] =
    if value >= 0 && value <= 65535
    then Right(value)
    else Left(s"U16 value out of range [0, 65535]: $value")

  def unsafe(value: Int): U16 =
    from(value).fold(msg => throw new IllegalArgumentException(msg), identity)

  extension (self: U16) inline def value: Int = self

opaque type U32 = Long

object U32:
  val MinValue: U32 = 0L
  val MaxValue: U32 = 4294967295L

  def from(value: Long): Either[String, U32] =
    if value >= 0L && value <= 4294967295L
    then Right(value)
    else Left(s"U32 value out of range [0, 4294967295]: $value")

  def unsafe(value: Long): U32 =
    from(value).fold(msg => throw new IllegalArgumentException(msg), identity)

  extension (self: U32) inline def value: Long = self

opaque type U64 = BigInt

object U64:
  val MinValue: U64 = BigInt(0)
  val MaxValue: U64 = BigInt(CborValidation.MaxU64)

  def from(value: BigInt): Either[String, U64] =
    if value >= 0 && value <= MaxValue
    then Right(value)
    else Left(s"U64 value out of range [0, $MaxValue]: $value")

  def fromLong(value: Long): Either[String, U64] =
    if value >= 0L
    then Right(BigInt(value))
    else Left(s"U64 value must be non-negative: $value")

  def unsafe(value: BigInt): U64 =
    from(value).fold(msg => throw new IllegalArgumentException(msg), identity)

  extension (self: U64)
    inline def value: BigInt     = self
    def toBigInteger: BigInteger = self.bigInteger

opaque type F16 = Float

object F16:
  def from(value: Float): Either[String, F16] =
    CborValidation.floatToHalfExact(value) match
      case Some(_) => Right(value)
      case None    => Left(s"Float value is not representable as IEEE-754 binary16: $value")

  def unsafe(value: Float): F16 =
    from(value).fold(msg => throw new IllegalArgumentException(msg), identity)

  extension (self: F16) inline def value: Float = self

enum SurrealDate:
  case NegInfinity
  case Value(date: LocalDate)
  case Infinity

  def toEpochDay: Int =
    this match
      case NegInfinity => CborValidation.MinDateDays
      case Value(date) => date.toEpochDay.toInt
      case Infinity    => CborValidation.MaxDateDays

  def toLocalDate: Option[LocalDate] =
    this match
      case Value(date) => Some(date)
      case _           => None

object SurrealDate:
  def fromEpochDay(days: Int): Either[String, SurrealDate] =
    if days < CborValidation.MinDateDays || days > CborValidation.MaxDateDays
    then Left(s"SurrealDate epoch day out of range [${CborValidation.MinDateDays}, ${CborValidation.MaxDateDays}]: $days")
    else if days == CborValidation.MinDateDays
    then Right(NegInfinity)
    else if days == CborValidation.MaxDateDays
    then Right(Infinity)
    else Right(Value(LocalDate.ofEpochDay(days.toLong)))

  def fromLocalDate(date: LocalDate): Either[String, SurrealDate] =
    val days = date.toEpochDay
    if days <= CborValidation.MinDateDays || days >= CborValidation.MaxDateDays
    then Left(s"LocalDate out of finite SurrealDB date range: $date")
    else Right(Value(date))

opaque type SurrealTime = Long

object SurrealTime:
  val Midnight: SurrealTime = 0L
  val EndOfDay: SurrealTime = CborValidation.MaxTimeNanos

  def fromNanoOfDay(nanos: Long): Either[String, SurrealTime] =
    if nanos >= 0L && nanos <= CborValidation.MaxTimeNanos
    then Right(nanos)
    else Left(s"SurrealTime nanos out of range [0, ${CborValidation.MaxTimeNanos}]: $nanos")

  def fromLocalTime(time: LocalTime): SurrealTime =
    time.toNanoOfDay

  def unsafe(nanos: Long): SurrealTime =
    fromNanoOfDay(nanos).fold(msg => throw new IllegalArgumentException(msg), identity)

  extension (self: SurrealTime)
    inline def nanoOfDay: Long         = self
    def isEndOfDay: Boolean            = self == CborValidation.MaxTimeNanos
    def toLocalTime: Option[LocalTime] =
      if self == CborValidation.MaxTimeNanos
      then None
      else Some(LocalTime.ofNanoOfDay(self))

enum SurrealTimestamp:
  case NegInfinity
  case Value(epochSeconds: Long, nanos: Int)
  case Infinity

  def toEpochParts: (Long, Int) =
    this match
      case NegInfinity           => (CborValidation.MinChronoSec, 0)
      case Value(seconds, nanos) => (seconds, nanos)
      case Infinity              => (CborValidation.MaxChronoSec, 999999999)

  def toLocalDateTime: Option[LocalDateTime] =
    this match
      case Value(seconds, nanos) => Some(LocalDateTime.ofEpochSecond(seconds, nanos, ZoneOffset.UTC))
      case _                     => None

object SurrealTimestamp:
  def fromEpochParts(seconds: Long, nanos: Int): Either[String, SurrealTimestamp] =
    if nanos < 0 || nanos > 999999999
    then Left(s"SurrealTimestamp nanos out of range [0, 999999999]: $nanos")
    else if seconds < CborValidation.MinChronoSec || seconds > CborValidation.MaxChronoSec
    then Left(s"SurrealTimestamp seconds out of range: $seconds")
    else if seconds == CborValidation.MinChronoSec && nanos == 0
    then Right(NegInfinity)
    else if seconds == CborValidation.MaxChronoSec && nanos == 999999999
    then Right(Infinity)
    else Right(Value(seconds, nanos))

  def fromLocalDateTime(ldt: LocalDateTime): Either[String, SurrealTimestamp] =
    fromEpochParts(ldt.toEpochSecond(ZoneOffset.UTC), ldt.getNano)

final case class SurrealInterval(months: Int, days: Int, micros: Long)

final case class SurrealDuration private (seconds: BigInt, nanos: Int):
  def toFiniteDuration: Option[FiniteDuration] =
    if seconds.isValidLong
    then
      val secLong = seconds.toLong
      if secLong >= 0L && secLong <= Long.MaxValue / 1000000000L
      then
        val totalNanos = secLong * 1000000000L + nanos.toLong
        if totalNanos >= 0L
        then Some(FiniteDuration(totalNanos, NANOSECONDS))
        else None
      else None
    else None

object SurrealDuration:
  val Zero: SurrealDuration = new SurrealDuration(BigInt(0), 0)

  def from(seconds: BigInt, nanos: Int): Either[String, SurrealDuration] =
    if seconds < 0 || seconds > U64.MaxValue.value
    then Left(s"SurrealDuration seconds out of u64 range: $seconds")
    else if nanos < 0 || nanos > 999999999
    then Left(s"SurrealDuration nanos out of range [0, 999999999]: $nanos")
    else Right(new SurrealDuration(seconds, nanos))

  def unsafe(seconds: BigInt, nanos: Int): SurrealDuration =
    from(seconds, nanos).fold(msg => throw new IllegalArgumentException(msg), identity)

  def fromFiniteDuration(duration: FiniteDuration): Either[String, SurrealDuration] =
    val totalNanos = duration.toNanos
    if totalNanos < 0L
    then Left(s"SurrealDuration must be non-negative: $duration")
    else Right(new SurrealDuration(BigInt(totalNanos / 1000000000L), (totalNanos % 1000000000L).toInt))

  def fromJavaDuration(duration: java.time.Duration): Either[String, SurrealDuration] =
    if duration.isNegative
    then Left(s"SurrealDuration must be non-negative: $duration")
    else Right(new SurrealDuration(BigInt(duration.getSeconds), duration.getNano))

opaque type SurrealDecimal = String

object SurrealDecimal:
  def parse(raw: String): Either[String, SurrealDecimal] =
    CborValidation.validateDecimal96(raw)

  def from(value: BigDecimal): Either[String, SurrealDecimal] =
    CborValidation.validateDecimal96(value.bigDecimal.toPlainString)

  def unsafe(raw: String): SurrealDecimal =
    parse(raw).fold(msg => throw new IllegalArgumentException(msg), identity)

  extension (self: SurrealDecimal)
    inline def raw: String       = self
    def toBigDecimal: BigDecimal = BigDecimal(self)

opaque type SurrealBigDecimal = String

object SurrealBigDecimal:
  def parse(raw: String): Either[String, SurrealBigDecimal] =
    CborValidation.validateBigDecimal(raw)

  def from(value: BigDecimal): Either[String, SurrealBigDecimal] =
    CborValidation.validateBigDecimal(value.bigDecimal.toPlainString)

  def unsafe(raw: String): SurrealBigDecimal =
    parse(raw).fold(msg => throw new IllegalArgumentException(msg), identity)

  extension (self: SurrealBigDecimal)
    inline def raw: String       = self
    def toBigDecimal: BigDecimal = BigDecimal(self)

opaque type SurrealRegex = String

object SurrealRegex:
  def apply(pattern: String): SurrealRegex = pattern

  extension (self: SurrealRegex) inline def pattern: String = self

enum Nullable[+A]:
  case Value(value: A)
  case Null
  case None

  def toOption: Option[A] =
    this match
      case Value(value) => Some(value)
      case Null | None  => scala.None

object Nullable:
  def fromOption[A](opt: Option[A]): Nullable[A] =
    opt match
      case Some(v)    => Value(v)
      case scala.None => None

enum Bound[+A]:
  case Included(value: A)
  case Excluded(value: A)
  case Unbounded

final case class SurrealRange[+A](start: Bound[A], end: Bound[A])

final case class FileRef(bucket: String, key: String)

enum Geometry:
  case Point(x: Double, y: Double)
  case Line(points: Vector[Point])
  case Polygon(exterior: Line, interiors: Vector[Line])
  case MultiPoint(points: Vector[Point])
  case MultiLine(lines: Vector[Line])
  case MultiPolygon(polygons: Vector[Polygon])
  case Collection(geometries: Vector[Geometry])
