package surreal4s.codec.internal

import java.util.UUID
import java.math.{BigDecimal as JBigDecimal, BigInteger}

object CborValidation:
  val MinDateDays: Int         = -96465292
  val MaxDateDays: Int         = 95026236
  val MinChronoSec: Long       = -8334601228800L
  val MaxChronoSec: Long       = 8210266876799L
  val MaxTimeNanos: Long       = 86400000000000L
  val MaxU64: BigInteger       = new BigInteger("18446744073709551615")
  val MaxDec96: BigInteger     = BigInteger.ONE.shiftLeft(96).subtract(BigInteger.ONE)
  val MaxBigDecimalDigits: Int = 147455
  val MaxBigDecimalScale: Long = 294910L

  def validateDecimal96(raw: String): Either[String, String] =
    if raw.isEmpty || raw.head.isWhitespace || raw.last.isWhitespace
    then Left("Invalid decimal whitespace")
    else if raw.contains(',')
    then Left("Invalid decimal comma")
    else
      prescanDecimal(raw, 40, 100L) match
        case Left(err) => Left(err)
        case Right(_)  =>
          val bd =
            try Right(new JBigDecimal(raw))
            catch case _: NumberFormatException => Left("Invalid decimal format")
          bd.flatMap { dec =>
            if dec.scale() > 28
            then Left("Decimal scale exceeds 28")
            else if dec.scale() < 0 && dec.unscaledValue().multiply(BigInteger.TEN.pow(-dec.scale())).abs().compareTo(MaxDec96) > 0
            then Left("Decimal exceeds 96-bit mantissa")
            else
              val stripped = dec.stripTrailingZeros()
              val norm     =
                if stripped.scale() < 0
                then stripped.setScale(0)
                else stripped
              if norm.scale() > 28
              then Left("Decimal scale exceeds 28")
              else if norm.unscaledValue().abs().compareTo(MaxDec96) > 0
              then Left("Decimal mantissa exceeds 96 bits")
              else Right(norm.toPlainString)
          }
  end validateDecimal96

  def validateBigDecimal(raw: String): Either[String, String] =
    if raw.isEmpty || raw.head.isWhitespace || raw.last.isWhitespace
    then Left("Invalid bigdecimal whitespace")
    else if raw.contains(',')
    then Left("Invalid bigdecimal comma")
    else
      prescanDecimal(raw, MaxBigDecimalDigits, MaxBigDecimalScale).flatMap { _ =>
        try Right(new JBigDecimal(raw).toPlainString)
        catch case _: NumberFormatException => Left("Invalid bigdecimal format")
      }

  def fitsDecimal96(value: BigDecimal): Boolean =
    validateDecimal96(value.bigDecimal.toPlainString).isRight

  private def prescanDecimal(raw: String, maxDigits: Int, maxScale: Long): Either[String, Unit] =
    val n               = raw.length
    var i               = 0
    if i < n && (raw.charAt(i) == '+' || raw.charAt(i) == '-')
    then i += 1
    var intDigits       = 0
    var fracDigits      = 0
    var seenDot         = false
    var firstNonZeroIdx = -1
    var lastNonZeroIdx  = -1
    var totalMantDigits = 0
    while i < n && raw.charAt(i) != 'e' && raw.charAt(i) != 'E' do
      val ch = raw.charAt(i)
      if ch >= '0' && ch <= '9' then
        totalMantDigits += 1
        if ch != '0' then
          if firstNonZeroIdx < 0
          then firstNonZeroIdx = totalMantDigits
          lastNonZeroIdx = totalMantDigits
        if seenDot
        then fracDigits += 1
        else intDigits += 1
        if totalMantDigits > maxDigits * 2 && lastNonZeroIdx >= 0 && (lastNonZeroIdx - firstNonZeroIdx + 1) > maxDigits
        then return Left(s"Decimal exceeds maximum $maxDigits significant digits")
        i += 1
      else if ch == '.' && !seenDot then
        seenDot = true
        i += 1
      else return Left("Invalid character in decimal")
    if intDigits == 0 && fracDigits == 0
    then return Left("Decimal has no digits")
    val sigDigits       =
      if firstNonZeroIdx < 0
      then 1
      else lastNonZeroIdx - firstNonZeroIdx + 1
    if sigDigits > maxDigits
    then return Left(s"Decimal exceeds maximum $maxDigits significant digits")
    var exp             = 0L
    if i < n then
      i += 1
      var expNeg = false
      if i < n && (raw.charAt(i) == '+' || raw.charAt(i) == '-') then
        expNeg = raw.charAt(i) == '-'
        i += 1
      if i >= n
      then return Left("Missing exponent digits")
      while i < n do
        val ch = raw.charAt(i)
        if ch < '0' || ch > '9'
        then return Left("Invalid exponent digit")
        if exp <= maxScale + totalMantDigits.toLong + 10L
        then exp = exp * 10L + (ch - '0').toLong
        i += 1
      if expNeg
      then exp = -exp
    val effectiveScale  = fracDigits.toLong - exp
    if effectiveScale > maxScale || effectiveScale < -maxScale
    then Left(s"Decimal scale exceeds limit $maxScale")
    else Right(())
  end prescanDecimal

  def halfToFloat(bits: Int): Float =
    val sign  = (bits >>> 15) & 1
    val exp   = (bits >>> 10) & 0x1f
    val mant  = bits & 0x3ff
    val fBits =
      if exp == 0 then
        if mant == 0
        then sign << 31
        else
          var m = mant
          var e = -14
          while (m & 0x400) == 0 do
            m <<= 1
            e -= 1
          m &= 0x3ff
          (sign << 31) | ((e + 127) << 23) | (m << 13)
      else if exp == 31 then
        if mant == 0
        then (sign << 31) | 0x7f800000
        else (sign << 31) | 0x7fc00000 | (mant << 13)
      else (sign << 31) | ((exp - 15 + 127) << 23) | (mant << 13)
    java.lang.Float.intBitsToFloat(fBits)
  end halfToFloat

  def floatToHalfExact(f: Float): Option[Int] =
    val bits = halfBits(f)
    if bits < 0
    then None
    else Some(bits)

  private[codec] def halfBits(f: Float): Int =
    if java.lang.Float.isNaN(f)
    then 0x7e00
    else
      val bits = java.lang.Float.floatToRawIntBits(f)
      val sign = (bits >>> 31) & 1
      val exp  = ((bits >>> 23) & 0xff) - 127
      val mant = bits & 0x7fffff
      if exp == 128
      then (sign << 15) | 0x7c00
      else if exp == -127 && mant == 0
      then sign << 15
      else if exp >= -14 && exp <= 15 then
        if (mant & 0x1fff) != 0
        then -1
        else (sign << 15) | ((exp + 15) << 10) | (mant >>> 13)
      else if exp >= -24 && exp < -14 then
        val fullMant = mant | 0x800000
        val shift    = -14 - exp + 13
        if (fullMant & ((1 << shift) - 1)) != 0
        then -1
        else (sign << 15) | (fullMant >>> shift)
      else -1
  end halfBits

  def doubleToFloatExact(d: Double): Option[Float] =
    if java.lang.Double.isNaN(d)
    then Some(Float.NaN)
    else
      val f = d.toFloat
      if f.toDouble == d && java.lang.Double.doubleToRawLongBits(f.toDouble) == java.lang.Double.doubleToRawLongBits(d)
      then Some(f)
      else None

  def uuidToBytes(uuid: UUID): Array[Byte] =
    val out = new Array[Byte](16)
    val msb = uuid.getMostSignificantBits
    val lsb = uuid.getLeastSignificantBits
    var i   = 0
    while i < 8 do
      out(i) = ((msb >>> (56 - i * 8)) & 0xff).toByte
      out(8 + i) = ((lsb >>> (56 - i * 8)) & 0xff).toByte
      i += 1
    out

  def bytesToUuid(bytes: Array[Byte]): Either[String, UUID] =
    if bytes.length != 16
    then Left(s"UUID must be 16 bytes, got ${bytes.length}")
    else
      var msb = 0L
      var lsb = 0L
      var i   = 0
      while i < 8 do
        msb = (msb << 8) | (bytes(i) & 0xffL)
        lsb = (lsb << 8) | (bytes(8 + i) & 0xffL)
        i += 1
      Right(new UUID(msb, lsb))
