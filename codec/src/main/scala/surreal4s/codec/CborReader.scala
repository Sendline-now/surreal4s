package surreal4s.codec

import java.nio.{ByteBuffer, ByteOrder}
import java.lang.invoke.{MethodHandles, VarHandle}
import java.math.BigInteger
import java.util.{Arrays, UUID}
import java.io.ByteArrayOutputStream
import java.nio.charset.{CodingErrorAction, StandardCharsets}

import scala.collection.mutable

import surreal4s.*
import surreal4s.codec.internal.{CborValidation, RecordIdParser}

final class CborReader(
    private val buf: Array[Byte],
    private val limit: Int,
    val cbor2: Boolean = true,
):
  def this(bytes: Array[Byte], cbor2: Boolean) = this(bytes, bytes.length, cbor2)
  def this(bytes: Array[Byte]) = this(bytes, bytes.length, true)

  private var pos     = 0
  private var integer = 0L

  def position: Int = pos

  def seek(target: Int): Unit = pos = target

  def hasRemaining: Boolean = pos < limit

  def remaining: Int = limit - pos

  def peekByte(path: FieldPath): Either[DecodingError, Int] =
    if pos >= limit
    then Left(DecodingError.MalformedCbor(path, "Unexpected end of CBOR input"))
    else Right(buf(pos) & 0xff)

  def isNull: Boolean =
    pos < limit && (buf(pos) & 0xff) == 0xf6

  def isNoneTag: Boolean =
    val saved = pos
    if pos >= limit then false
    else
      val b  = buf(pos) & 0xff
      val m  = b >>> 5
      val ai = b & 0x1f
      if m != 6 then false
      else
        pos += 1
        val ok =
          try
            val tag = readUnsignedArgUnsafe(ai, FieldPath.Root)
            tag == 6L && pos < limit && (buf(pos) & 0xff) == 0xf6
          catch case _: CborReader.ReadFailure => false
        pos = saved
        ok

  def isNullOrNone: Boolean = isNull || isNoneTag

  def consumeNullOrNone(path: FieldPath): Either[DecodingError, Boolean] =
    if isNull then
      pos += 1
      Right(true)
    else if isNoneTag then
      runSafely {
        val b    = readByteUnsafe(path)
        val tag  = readUnsignedArgUnsafe(b & 0x1f, path)
        if tag != 6L
        then fail(DecodingError.MalformedCbor(path, s"Expected tag 6, got $tag"))
        val next = readByteUnsafe(path)
        if next != 0xf6
        then fail(DecodingError.MalformedCbor(path, s"Tag 6 requires CBOR null, got 0x${next.toHexString}"))
        true
      }
    else Right(false)

  def isBreak: Boolean =
    pos < limit && (buf(pos) & 0xff) == 0xff

  def consumeBreak(path: FieldPath): Either[DecodingError, Unit] =
    if isBreak then
      pos += 1
      Right(())
    else Left(DecodingError.MalformedCbor(path, "Expected CBOR break byte"))

  def readMapHeader(path: FieldPath): Either[DecodingError, Int] =
    runSafely {
      val b  = readByteUnsafe(path)
      val m  = b >>> 5
      val ai = b & 0x1f
      if m == 6 then handleUnexpectedTag(ai, path, "object")
      else if m != 5 then fail(DecodingError.TypeMismatch(path, "object", majorName(m, ai)))
      else if ai == 31 then -1
      else checkLenUnsafe(readUnsignedArgUnsafe(ai, path), path)
    }

  def readArrayHeader(path: FieldPath): Either[DecodingError, Int] =
    runSafely {
      val b  = readByteUnsafe(path)
      val m  = b >>> 5
      val ai = b & 0x1f
      if m == 6 then handleUnexpectedTag(ai, path, "array")
      else if m != 4 then fail(DecodingError.TypeMismatch(path, "array", majorName(m, ai)))
      else if ai == 31 then -1
      else checkLenUnsafe(readUnsignedArgUnsafe(ai, path), path)
    }

  def readSetHeader(path: FieldPath): Either[DecodingError, Int] =
    runSafely {
      val b  = readByteUnsafe(path)
      val m  = b >>> 5
      val ai = b & 0x1f
      if m == 6 then
        val tag = readUnsignedArgUnsafe(ai, path)
        if tag == 56L then
          val ab  = readByteUnsafe(path)
          val am  = ab >>> 5
          val aai = ab & 0x1f
          if am != 4
          then fail(DecodingError.MalformedCbor(path, "Tag 56 requires array payload"))
          if aai == 31
          then -1
          else checkLenUnsafe(readUnsignedArgUnsafe(aai, path), path)
        else failTag(tag, path, "set")
      else if m == 4 then
        if ai == 31
        then -1
        else checkLenUnsafe(readUnsignedArgUnsafe(ai, path), path)
      else fail(DecodingError.TypeMismatch(path, "set", majorName(m, ai)))
    }

  def readMapKey(path: FieldPath): Either[DecodingError, String] =
    runSafely(readMapKeyUnsafe(path))

  def readString(path: FieldPath): Either[DecodingError, String] =
    runSafely {
      val b  = readByteUnsafe(path)
      val m  = b >>> 5
      val ai = b & 0x1f
      if m == 3 then readTextItemUnsafe(ai, path)
      else if m == 6 then handleUnexpectedTag(ai, path, "string")
      else fail(DecodingError.TypeMismatch(path, "string", majorName(m, ai)))
    }

  def readBoolean(path: FieldPath): Either[DecodingError, Boolean] =
    runSafely {
      val b  = readByteUnsafe(path)
      val m  = b >>> 5
      val ai = b & 0x1f
      if m == 7 && ai == 20 then false
      else if m == 7 && ai == 21 then true
      else if m == 6 then handleUnexpectedTag(ai, path, "boolean")
      else fail(DecodingError.TypeMismatch(path, "boolean", majorName(m, ai)))
    }

  def readBytes(path: FieldPath): Either[DecodingError, Array[Byte]] =
    runSafely {
      val b  = readByteUnsafe(path)
      val m  = b >>> 5
      val ai = b & 0x1f
      if m == 2 then readBytesItemUnsafe(ai, path)
      else if m == 6 then handleUnexpectedTag(ai, path, "bytes")
      else fail(DecodingError.TypeMismatch(path, "bytes", majorName(m, ai)))
    }

  def readSignedBigInt(path: FieldPath, targetType: String): Either[DecodingError, BigInt] =
    runSafely(readIntegerBigIntUnsafe(path, targetType))

  def readLong(path: FieldPath): Either[DecodingError, Long] =
    runSafely {
      val start = pos
      if readPlainInteger(path) && true then integer
      else
        pos = start
        val n = readIntegerBigIntUnsafe(path, "Long")
        if n.isValidLong
        then n.toLong
        else fail(DecodingError.NumericOverflow(path, n.toString, "Long"))
    }

  def readInt(path: FieldPath): Either[DecodingError, Int] =
    runSafely {
      val start = pos
      if readPlainInteger(path) && integer.isValidInt then integer.toInt
      else
        pos = start
        val n = readIntegerBigIntUnsafe(path, "Int")
        if n.isValidInt
        then n.toInt
        else fail(DecodingError.NumericOverflow(path, n.toString, "Int"))
    }

  def readShort(path: FieldPath): Either[DecodingError, Short] =
    runSafely {
      val n = readIntegerBigIntUnsafe(path, "Short")
      if n.isValidShort
      then n.toShort
      else fail(DecodingError.NumericOverflow(path, n.toString, "Short"))
    }

  def readByteValue(path: FieldPath): Either[DecodingError, Byte] =
    runSafely {
      val n = readIntegerBigIntUnsafe(path, "Byte")
      if n.isValidByte
      then n.toByte
      else fail(DecodingError.NumericOverflow(path, n.toString, "Byte"))
    }

  def readBigInt(path: FieldPath): Either[DecodingError, BigInt] =
    runSafely(readArbitraryBigIntUnsafe(path))

  def readDouble(path: FieldPath): Either[DecodingError, Double] =
    runSafely(readDoubleLenientUnsafe(path))

  def readFloat(path: FieldPath): Either[DecodingError, Float] =
    runSafely {
      val d = readFloatDoubleUnsafe(path, "Float")
      if java.lang.Double.isNaN(d) || java.lang.Double.isInfinite(d) then d.toFloat
      else
        val f = d.toFloat
        if java.lang.Float.isInfinite(f) || f.toDouble != d
        then fail(DecodingError.NumericOverflow(path, d.toString, "Float"))
        else f
    }

  def readUuid(path: FieldPath): Either[DecodingError, UUID] =
    runSafely {
      val b  = readByteUnsafe(path)
      val m  = b >>> 5
      val ai = b & 0x1f
      if m == 6 then
        val tag = readUnsignedArgUnsafe(ai, path)
        if tag == 37L then readUuidPayloadUnsafe(path)
        else failTag(tag, path, "uuid")
      else fail(DecodingError.TypeMismatch(path, "uuid", majorName(m, ai)))
    }

  def readRecordId(path: FieldPath): Either[DecodingError, (String, RecordKey)] =
    runSafely {
      val b  = readByteUnsafe(path)
      val m  = b >>> 5
      val ai = b & 0x1f
      if m == 6 then
        val tag = readUnsignedArgUnsafe(ai, path)
        if tag == 8L then readRecordIdPayloadUnsafe(path)
        else failTag(tag, path, "record")
      else fail(DecodingError.TypeMismatch(path, "record", majorName(m, ai)))
    }

  def readValue(path: FieldPath = FieldPath.Root): Either[DecodingError, SurrealValue] =
    runSafely(readValueUnsafe(path, 0))

  def skipValue(path: FieldPath = FieldPath.Root): Either[DecodingError, Unit] =
    runSafely(skipValueUnsafe(path, 0))

  private[codec] def skipKey(encoded: Array[Byte]): Boolean =
    val end     = pos + encoded.length
    val matches = end <= limit && Arrays.equals(buf, pos, end, encoded, 0, encoded.length)
    if matches then pos = end
    matches

  private def readPlainInteger(path: FieldPath): Boolean =
    val b  = readByteUnsafe(path)
    val ai = b & 0x1f
    (b >>> 5) match
      case 0 =>
        integer = readUnsignedArgUnsafe(ai, path)
        integer >= 0L
      case 1 =>
        val arg = readUnsignedArgUnsafe(ai, path)
        integer = -1L - arg
        arg >= 0L
      case 6 =>
        val tag = readUnsignedArgUnsafe(ai, path)
        cbor2 && (tag == 184L || tag == 182L || tag == 180L) && pos < limit && (buf(pos) & 0xff) < 0x40 && {
          integer = readRawSignedLongUnsafe(path)
          if tag == 184L then integer.isValidInt
          else if tag == 182L then integer.isValidShort
          else integer.isValidByte
        }
      case _ => false
    end match
  end readPlainInteger

  private inline def runSafely[A](inline body: A): Either[DecodingError, A] =
    try Right(body)
    catch case e: CborReader.ReadFailure => Left(e.error)

  private def fail(error: DecodingError): Nothing =
    throw new CborReader.ReadFailure(error)

  private def checkDepth(depth: Int, path: FieldPath): Unit =
    if depth > CborReader.MaxNestingDepth
    then fail(DecodingError.MalformedCbor(path, s"Maximum CBOR nesting depth ${CborReader.MaxNestingDepth} exceeded"))

  private def readByteUnsafe(path: FieldPath): Int =
    if pos >= limit
    then fail(DecodingError.MalformedCbor(path, "Unexpected end of CBOR input"))
    val b = buf(pos) & 0xff
    pos += 1
    b

  private def requireBytes(count: Int, path: FieldPath): Unit =
    if count > limit - pos
    then fail(DecodingError.MalformedCbor(path, "Unexpected end of CBOR input"))

  private def readUnsignedArgUnsafe(ai: Int, path: FieldPath): Long =
    if ai < 24 then ai.toLong
    else if ai == 24 then readByteUnsafe(path).toLong
    else if ai == 25 then (readByteUnsafe(path).toLong << 8) | readByteUnsafe(path).toLong
    else if ai == 26 then
      requireBytes(4, path)
      val v = (CborReader.Ints.get(buf, pos): Int).toLong & 0xffffffffL
      pos += 4
      v
    else if ai == 27 then
      requireBytes(8, path)
      val v = CborReader.Longs.get(buf, pos): Long
      pos += 8
      v
    else fail(DecodingError.MalformedCbor(path, s"Invalid additional info: $ai"))
  end readUnsignedArgUnsafe

  private def checkLenUnsafe(length: Long, path: FieldPath): Int =
    if java.lang.Long.compareUnsigned(length, Int.MaxValue.toLong) > 0
    then fail(DecodingError.MalformedCbor(path, s"Length exceeds maximum supported size: ${java.lang.Long.toUnsignedString(length)}"))
    length.toInt

  private def readUtf8StrictUnsafe(count: Int, path: FieldPath): String =
    if count < 0 || count > limit - pos
    then fail(DecodingError.MalformedCbor(path, s"Truncated UTF-8 text: need $count bytes"))
    var ascii = true
    var i     = pos
    val end   = pos + count
    while i < end && ascii do
      if buf(i) < 0
      then ascii = false
      i += 1
    val out   =
      if ascii then new String(buf, pos, count, StandardCharsets.ISO_8859_1)
      else
        val decoder = StandardCharsets.UTF_8
          .newDecoder()
          .onMalformedInput(CodingErrorAction.REPORT)
          .onUnmappableCharacter(CodingErrorAction.REPORT)
        try decoder.decode(ByteBuffer.wrap(buf, pos, count)).toString
        catch case e: Exception => fail(DecodingError.MalformedCbor(path, s"Invalid UTF-8: ${e.getMessage}"))
    pos = end
    out

  private def readBytesRawUnsafe(count: Int, path: FieldPath): Array[Byte] =
    if count < 0 || count > limit - pos
    then fail(DecodingError.MalformedCbor(path, s"Truncated byte string: need $count bytes"))
    val out = Arrays.copyOfRange(buf, pos, pos + count)
    pos += count
    out

  private def readBytesItemUnsafe(ai: Int, path: FieldPath): Array[Byte] =
    if ai == 31 then
      val baos = new ByteArrayOutputStream()
      var done = false
      while !done do
        val b = readByteUnsafe(path)
        if b == 0xff then done = true
        else
          val m     = b >>> 5
          val a     = b & 0x1f
          if m != 2 || a == 31
          then fail(DecodingError.MalformedCbor(path, "Indefinite byte string chunk must be a definite byte string"))
          val chunk = readBytesRawUnsafe(checkLenUnsafe(readUnsignedArgUnsafe(a, path), path), path)
          baos.write(chunk)
      baos.toByteArray
    else readBytesRawUnsafe(checkLenUnsafe(readUnsignedArgUnsafe(ai, path), path), path)

  private def readTextItemUnsafe(ai: Int, path: FieldPath): String =
    if ai == 31 then
      val sb   = new StringBuilder
      var done = false
      while !done do
        val b = readByteUnsafe(path)
        if b == 0xff then done = true
        else
          val m = b >>> 5
          val a = b & 0x1f
          if m != 3 || a == 31
          then fail(DecodingError.MalformedCbor(path, "Indefinite text chunk must be a definite text string"))
          sb.append(readUtf8StrictUnsafe(checkLenUnsafe(readUnsignedArgUnsafe(a, path), path), path)): Unit
      sb.toString
    else readUtf8StrictUnsafe(checkLenUnsafe(readUnsignedArgUnsafe(ai, path), path), path)

  private def readMapKeyUnsafe(path: FieldPath): String =
    val b  = readByteUnsafe(path)
    val m  = b >>> 5
    val ai = b & 0x1f
    if m != 3
    then fail(DecodingError.MalformedCbor(path, s"Map key must be text, got ${majorName(m, ai)}"))
    readTextItemUnsafe(ai, path)

  private def readRawUnsignedBigIntUnsafe(path: FieldPath): BigInt =
    val b   = readByteUnsafe(path)
    val m   = b >>> 5
    val ai  = b & 0x1f
    if m != 0
    then fail(DecodingError.MalformedCbor(path, s"Expected unsigned integer, got ${majorName(m, ai)}"))
    val arg = readUnsignedArgUnsafe(ai, path)
    if arg >= 0L
    then BigInt(arg)
    else BigInt(new BigInteger(java.lang.Long.toUnsignedString(arg)))

  private def readRawSignedLongUnsafe(path: FieldPath): Long =
    val b  = readByteUnsafe(path)
    val m  = b >>> 5
    val ai = b & 0x1f
    if m == 0 then
      val arg = readUnsignedArgUnsafe(ai, path)
      if arg < 0L
      then fail(DecodingError.NumericOverflow(path, java.lang.Long.toUnsignedString(arg), "i64"))
      arg
    else if m == 1 then
      val arg = readUnsignedArgUnsafe(ai, path)
      if arg < 0L
      then fail(DecodingError.NumericOverflow(path, s"-${new BigInteger(java.lang.Long.toUnsignedString(arg)).add(BigInteger.ONE)}", "i64"))
      -1L - arg
    else fail(DecodingError.MalformedCbor(path, s"Expected integer, got ${majorName(m, ai)}"))

  private def readRawFloatUnsafe(path: FieldPath): Double =
    val b  = readByteUnsafe(path)
    val m  = b >>> 5
    val ai = b & 0x1f
    if m != 7
    then fail(DecodingError.MalformedCbor(path, s"Expected float, got ${majorName(m, ai)}"))
    readFloatPayloadUnsafe(ai, path)

  private def readFloatPayloadUnsafe(ai: Int, path: FieldPath): Double =
    if ai == 25 then
      val bits = (readByteUnsafe(path) << 8) | readByteUnsafe(path)
      CborValidation.halfToFloat(bits).toDouble
    else if ai == 26 then java.lang.Float.intBitsToFloat(readUnsignedArgUnsafe(ai, path).toInt).toDouble
    else if ai == 27 then java.lang.Double.longBitsToDouble(readUnsignedArgUnsafe(ai, path))
    else fail(DecodingError.MalformedCbor(path, s"Invalid float additional info: $ai"))

  private def readIntegerBigIntUnsafe(path: FieldPath, targetType: String): BigInt =
    val b  = readByteUnsafe(path)
    val m  = b >>> 5
    val ai = b & 0x1f
    if m == 0 then
      val arg = readUnsignedArgUnsafe(ai, path)
      if arg >= 0L
      then BigInt(arg)
      else fail(DecodingError.NumericOverflow(path, java.lang.Long.toUnsignedString(arg), targetType))
    else if m == 1 then
      val arg = readUnsignedArgUnsafe(ai, path)
      if arg >= 0L
      then BigInt(-1L - arg)
      else fail(DecodingError.NumericOverflow(path, s"-${new BigInteger(java.lang.Long.toUnsignedString(arg)).add(BigInteger.ONE)}", targetType))
    else if m == 6 then
      val tag = readUnsignedArgUnsafe(ai, path)
      tag match
        case 180L  =>
          requireCbor2Unsafe(180L, path)
          val n = readRawSignedLongUnsafe(path)
          if n < Byte.MinValue || n > Byte.MaxValue
          then fail(DecodingError.NumericOverflow(path, n.toString, "i8"))
          BigInt(n)
        case 181L  =>
          requireCbor2Unsafe(181L, path)
          val n = readRawUnsignedBigIntUnsafe(path)
          if n > 255
          then fail(DecodingError.NumericOverflow(path, n.toString, "u8"))
          n
        case 182L  =>
          requireCbor2Unsafe(182L, path)
          val n = readRawSignedLongUnsafe(path)
          if n < Short.MinValue || n > Short.MaxValue
          then fail(DecodingError.NumericOverflow(path, n.toString, "i16"))
          BigInt(n)
        case 183L  =>
          requireCbor2Unsafe(183L, path)
          val n = readRawUnsignedBigIntUnsafe(path)
          if n > 65535
          then fail(DecodingError.NumericOverflow(path, n.toString, "u16"))
          n
        case 184L  =>
          requireCbor2Unsafe(184L, path)
          val n = readRawSignedLongUnsafe(path)
          if n < Int.MinValue || n > Int.MaxValue
          then fail(DecodingError.NumericOverflow(path, n.toString, "i32"))
          BigInt(n)
        case 185L  =>
          requireCbor2Unsafe(185L, path)
          val n = readRawUnsignedBigIntUnsafe(path)
          if n > 4294967295L
          then fail(DecodingError.NumericOverflow(path, n.toString, "u32"))
          n
        case 186L  =>
          requireCbor2Unsafe(186L, path)
          readRawUnsignedBigIntUnsafe(path)
        case other =>
          failTag(other, path, targetType)
    else fail(DecodingError.TypeMismatch(path, targetType, majorName(m, ai)))
  end readIntegerBigIntUnsafe

  private def readArbitraryBigIntUnsafe(path: FieldPath): BigInt =
    val b  = readByteUnsafe(path)
    val m  = b >>> 5
    val ai = b & 0x1f
    if m == 0 then
      val arg = readUnsignedArgUnsafe(ai, path)
      if arg >= 0L
      then BigInt(arg)
      else BigInt(new BigInteger(java.lang.Long.toUnsignedString(arg)))
    else if m == 1 then
      val arg = readUnsignedArgUnsafe(ai, path)
      if arg >= 0L
      then BigInt(-1L - arg)
      else BigInt(new BigInteger(java.lang.Long.toUnsignedString(arg)).add(BigInteger.ONE).negate())
    else if m == 6 then
      val tag = readUnsignedArgUnsafe(ai, path)
      tag match
        case 2L    =>
          val pb = readByteUnsafe(path)
          if (pb >>> 5) != 2
          then fail(DecodingError.MalformedCbor(path, "Tag 2 requires byte string"))
          val bs = readBytesItemUnsafe(pb & 0x1f, path)
          BigInt(new BigInteger(1, bs))
        case 3L    =>
          val pb = readByteUnsafe(path)
          if (pb >>> 5) != 2
          then fail(DecodingError.MalformedCbor(path, "Tag 3 requires byte string"))
          val bs = readBytesItemUnsafe(pb & 0x1f, path)
          BigInt(new BigInteger(1, bs).add(BigInteger.ONE).negate())
        case 10L   =>
          val pb  = readByteUnsafe(path)
          if (pb >>> 5) != 3
          then fail(DecodingError.MalformedCbor(path, "Tag 10 requires text"))
          val raw = readTextItemUnsafe(pb & 0x1f, path)
          SurrealDecimal.parse(raw).fold(msg => fail(DecodingError.ValidationFailed(path, msg)), _ => ())
          parseWholeDecimalUnsafe(raw, path)
        case 192L  =>
          requireCbor2Unsafe(192L, path)
          val pb  = readByteUnsafe(path)
          if (pb >>> 5) != 3
          then fail(DecodingError.MalformedCbor(path, "Tag 192 requires text"))
          val raw = readTextItemUnsafe(pb & 0x1f, path)
          SurrealBigDecimal.parse(raw).fold(msg => fail(DecodingError.ValidationFailed(path, msg)), _ => ())
          parseWholeDecimalUnsafe(raw, path)
        case 180L  =>
          requireCbor2Unsafe(180L, path)
          val n = readRawSignedLongUnsafe(path)
          if n < Byte.MinValue || n > Byte.MaxValue
          then fail(DecodingError.NumericOverflow(path, n.toString, "i8"))
          BigInt(n)
        case 181L  =>
          requireCbor2Unsafe(181L, path)
          val n = readRawUnsignedBigIntUnsafe(path)
          if n > 255
          then fail(DecodingError.NumericOverflow(path, n.toString, "u8"))
          n
        case 182L  =>
          requireCbor2Unsafe(182L, path)
          val n = readRawSignedLongUnsafe(path)
          if n < Short.MinValue || n > Short.MaxValue
          then fail(DecodingError.NumericOverflow(path, n.toString, "i16"))
          BigInt(n)
        case 183L  =>
          requireCbor2Unsafe(183L, path)
          val n = readRawUnsignedBigIntUnsafe(path)
          if n > 65535
          then fail(DecodingError.NumericOverflow(path, n.toString, "u16"))
          n
        case 184L  =>
          requireCbor2Unsafe(184L, path)
          val n = readRawSignedLongUnsafe(path)
          if n < Int.MinValue || n > Int.MaxValue
          then fail(DecodingError.NumericOverflow(path, n.toString, "i32"))
          BigInt(n)
        case 185L  =>
          requireCbor2Unsafe(185L, path)
          val n = readRawUnsignedBigIntUnsafe(path)
          if n > 4294967295L
          then fail(DecodingError.NumericOverflow(path, n.toString, "u32"))
          n
        case 186L  =>
          requireCbor2Unsafe(186L, path)
          readRawUnsignedBigIntUnsafe(path)
        case other =>
          failTag(other, path, "BigInt")
    else fail(DecodingError.TypeMismatch(path, "BigInt", majorName(m, ai)))
  end readArbitraryBigIntUnsafe

  private def parseWholeDecimalUnsafe(raw: String, path: FieldPath): BigInt =
    val bd = new java.math.BigDecimal(raw).stripTrailingZeros()
    if bd.scale() <= 0
    then BigInt(bd.toBigIntegerExact)
    else fail(DecodingError.TypeMismatch(path, "BigInt", "decimal"))

  private def intToExactDoubleUnsafe(n: BigInt, path: FieldPath): Double =
    val d = n.toDouble
    if java.lang.Double.isInfinite(d) || java.lang.Double.isNaN(d)
    then fail(DecodingError.NumericOverflow(path, n.toString, "Double"))
    else if new java.math.BigDecimal(d).compareTo(new java.math.BigDecimal(n.bigInteger)) == 0
    then d
    else fail(DecodingError.NumericOverflow(path, n.toString, "Double"))

  private def decimalToExactDoubleUnsafe(raw: String, path: FieldPath): Double =
    val bd = new java.math.BigDecimal(raw)
    val d  = bd.doubleValue()
    if java.lang.Double.isInfinite(d) || java.lang.Double.isNaN(d)
    then fail(DecodingError.NumericOverflow(path, raw, "Double"))
    else if java.math.BigDecimal.valueOf(d).compareTo(bd) == 0
    then d
    else fail(DecodingError.NumericOverflow(path, raw, "Double"))

  private def readDoubleLenientUnsafe(path: FieldPath): Double =
    val b  = readByteUnsafe(path)
    val m  = b >>> 5
    val ai = b & 0x1f
    if m == 7 && (ai == 25 || ai == 26 || ai == 27) then readFloatPayloadUnsafe(ai, path)
    else if m == 0 then
      val arg = readUnsignedArgUnsafe(ai, path)
      val n   = if arg >= 0L then BigInt(arg) else BigInt(new BigInteger(java.lang.Long.toUnsignedString(arg)))
      intToExactDoubleUnsafe(n, path)
    else if m == 1 then
      val arg = readUnsignedArgUnsafe(ai, path)
      val n   = if arg >= 0L then BigInt(-1L - arg) else BigInt(new BigInteger(java.lang.Long.toUnsignedString(arg)).add(BigInteger.ONE).negate())
      intToExactDoubleUnsafe(n, path)
    else if m == 6 then
      val tag = readUnsignedArgUnsafe(ai, path)
      tag match
        case 187L  =>
          requireCbor2Unsafe(187L, path)
          val d = readRawFloatUnsafe(path)
          val f = CborValidation.doubleToFloatExact(d).getOrElse(fail(DecodingError.ValidationFailed(path, s"Not an exact f16: $d")))
          CborValidation.floatToHalfExact(f).getOrElse(fail(DecodingError.ValidationFailed(path, s"Not an exact f16: $d"))): Unit
          f.toDouble
        case 188L  =>
          requireCbor2Unsafe(188L, path)
          val d = readRawFloatUnsafe(path)
          CborValidation.doubleToFloatExact(d).getOrElse(fail(DecodingError.ValidationFailed(path, s"Not an exact f32: $d"))).toDouble
        case 180L  =>
          requireCbor2Unsafe(180L, path)
          val n = readRawSignedLongUnsafe(path)
          if n < Byte.MinValue || n > Byte.MaxValue
          then fail(DecodingError.NumericOverflow(path, n.toString, "i8"))
          n.toDouble
        case 181L  =>
          requireCbor2Unsafe(181L, path)
          val n = readRawUnsignedBigIntUnsafe(path)
          if n > 255
          then fail(DecodingError.NumericOverflow(path, n.toString, "u8"))
          n.toDouble
        case 182L  =>
          requireCbor2Unsafe(182L, path)
          val n = readRawSignedLongUnsafe(path)
          if n < Short.MinValue || n > Short.MaxValue
          then fail(DecodingError.NumericOverflow(path, n.toString, "i16"))
          n.toDouble
        case 183L  =>
          requireCbor2Unsafe(183L, path)
          val n = readRawUnsignedBigIntUnsafe(path)
          if n > 65535
          then fail(DecodingError.NumericOverflow(path, n.toString, "u16"))
          n.toDouble
        case 184L  =>
          requireCbor2Unsafe(184L, path)
          val n = readRawSignedLongUnsafe(path)
          if n < Int.MinValue || n > Int.MaxValue
          then fail(DecodingError.NumericOverflow(path, n.toString, "i32"))
          n.toDouble
        case 185L  =>
          requireCbor2Unsafe(185L, path)
          val n = readRawUnsignedBigIntUnsafe(path)
          if n > 4294967295L
          then fail(DecodingError.NumericOverflow(path, n.toString, "u32"))
          n.toDouble
        case 186L  =>
          requireCbor2Unsafe(186L, path)
          intToExactDoubleUnsafe(readRawUnsignedBigIntUnsafe(path), path)
        case 10L   =>
          val pb  = readByteUnsafe(path)
          if (pb >>> 5) != 3
          then fail(DecodingError.MalformedCbor(path, "Tag 10 requires text"))
          val raw = readTextItemUnsafe(pb & 0x1f, path)
          SurrealDecimal.parse(raw).fold(msg => fail(DecodingError.ValidationFailed(path, msg)), _ => ())
          decimalToExactDoubleUnsafe(raw, path)
        case 192L  =>
          requireCbor2Unsafe(192L, path)
          val pb  = readByteUnsafe(path)
          if (pb >>> 5) != 3
          then fail(DecodingError.MalformedCbor(path, "Tag 192 requires text"))
          val raw = readTextItemUnsafe(pb & 0x1f, path)
          SurrealBigDecimal.parse(raw).fold(msg => fail(DecodingError.ValidationFailed(path, msg)), _ => ())
          decimalToExactDoubleUnsafe(raw, path)
        case other =>
          failTag(other, path, "Double")
    else fail(DecodingError.TypeMismatch(path, "Double", majorName(m, ai)))
  end readDoubleLenientUnsafe

  private def readFloatDoubleUnsafe(path: FieldPath, targetType: String): Double =
    val b  = readByteUnsafe(path)
    val m  = b >>> 5
    val ai = b & 0x1f
    if m == 7 && (ai == 25 || ai == 26 || ai == 27) then readFloatPayloadUnsafe(ai, path)
    else if m == 6 then
      val tag = readUnsignedArgUnsafe(ai, path)
      tag match
        case 187L  =>
          requireCbor2Unsafe(187L, path)
          val d = readRawFloatUnsafe(path)
          val f = CborValidation.doubleToFloatExact(d).getOrElse(fail(DecodingError.ValidationFailed(path, s"Not an exact f16: $d")))
          CborValidation.floatToHalfExact(f).getOrElse(fail(DecodingError.ValidationFailed(path, s"Not an exact f16: $d"))): Unit
          f.toDouble
        case 188L  =>
          requireCbor2Unsafe(188L, path)
          val d = readRawFloatUnsafe(path)
          CborValidation.doubleToFloatExact(d).getOrElse(fail(DecodingError.ValidationFailed(path, s"Not an exact f32: $d"))).toDouble
        case other =>
          failTag(other, path, targetType)
    else fail(DecodingError.TypeMismatch(path, targetType, majorName(m, ai)))

  private def handleUnexpectedTag(ai: Int, path: FieldPath, expected: String): Nothing =
    val tag = readUnsignedArgUnsafe(ai, path)
    failTag(tag, path, expected)

  private def failTag(tag: Long, path: FieldPath, expected: String): Nothing =
    if CborReader.isKnownTag(tag) then
      skipValueUnsafe(path, 0)
      fail(DecodingError.TypeMismatch(path, expected, CborReader.tagName(tag)))
    else
      skipValueUnsafe(path, 0)
      fail(DecodingError.UnknownTag(path, tag))

  private def requireCbor2Unsafe(tag: Long, path: FieldPath): Unit =
    if !cbor2 then
      skipValueUnsafe(path, 0)
      fail(DecodingError.UnknownTag(path, tag))

  private def readRawArrayLenUnsafe(path: FieldPath): Int =
    val b  = readByteUnsafe(path)
    val m  = b >>> 5
    val ai = b & 0x1f
    if m != 4
    then fail(DecodingError.MalformedCbor(path, s"Expected array, got ${majorName(m, ai)}"))
    if ai == 31
    then -1
    else checkLenUnsafe(readUnsignedArgUnsafe(ai, path), path)

  private def readUuidPayloadUnsafe(path: FieldPath): UUID =
    val b   = readByteUnsafe(path)
    val m   = b >>> 5
    val ai  = b & 0x1f
    if m != 2
    then fail(DecodingError.MalformedCbor(path, "Tag 37 requires byte string payload"))
    val raw = readBytesItemUnsafe(ai, path)
    CborValidation.bytesToUuid(raw).fold(msg => fail(DecodingError.ValidationFailed(path, msg)), identity)

  private def readRecordValuePayloadUnsafe(path: FieldPath): SurrealValue =
    val b  = readByteUnsafe(path)
    val m  = b >>> 5
    val ai = b & 0x1f
    if m == 4 then
      val items = readArrayItemsUnsafe(ai, path, 0)
      if items.size != 2
      then fail(DecodingError.InvalidRecordId(path, s"Tag 8 array must have 2 elements, got ${items.size}"))
      items(0) match
        case SurrealValue.Str(table) =>
          items(1) match
            case SurrealValue.Range(s, e) =>
              val parsed =
                for
                  sb <- RecordKey.boundFromValue(s)
                  eb <- RecordKey.boundFromValue(e)
                yield SurrealValue.RecordRangeVal(table, sb, eb)
              parsed.fold(msg => fail(DecodingError.InvalidRecordId(path, msg)), identity)
            case otherKey                 =>
              val key = RecordKey.fromSurrealValue(otherKey).fold(msg => fail(DecodingError.InvalidRecordId(path, msg)), identity)
              SurrealValue.RecordIdVal(table, key)
        case other                   =>
          fail(DecodingError.InvalidRecordId(path, s"Tag 8 table must be text, got ${other.typeName}"))
    else if m == 3 then
      val (table, key) = RecordIdParser.parse(readTextItemUnsafe(ai, path)).fold(msg => fail(DecodingError.InvalidRecordId(path, msg)), identity)
      SurrealValue.RecordIdVal(table, key)
    else fail(DecodingError.InvalidRecordId(path, "Tag 8 requires [table, key] array or string"))

  private def readRecordIdPayloadUnsafe(path: FieldPath): (String, RecordKey) =
    val b  = readByteUnsafe(path)
    val m  = b >>> 5
    val ai = b & 0x1f
    if m == 4 then
      val items = readArrayItemsUnsafe(ai, path, 0)
      if items.size != 2
      then fail(DecodingError.InvalidRecordId(path, s"Tag 8 array must have 2 elements, got ${items.size}"))
      items(0) match
        case SurrealValue.Str(table) =>
          val key = RecordKey.fromSurrealValue(items(1)).fold(msg => fail(DecodingError.InvalidRecordId(path, msg)), identity)
          (table, key)
        case other                   =>
          fail(DecodingError.InvalidRecordId(path, s"Tag 8 table must be text, got ${other.typeName}"))
    else if m == 3 then RecordIdParser.parse(readTextItemUnsafe(ai, path)).fold(msg => fail(DecodingError.InvalidRecordId(path, msg)), identity)
    else fail(DecodingError.InvalidRecordId(path, "Tag 8 requires [table, key] array or string"))

  private def readArrayItemsUnsafe(ai: Int, path: FieldPath, depth: Int): Vector[SurrealValue] =
    checkDepth(depth, path)
    if ai == 31 then
      val bld  = Vector.newBuilder[SurrealValue]
      var idx  = 0
      var done = false
      while !done do
        if pos >= limit
        then fail(DecodingError.MalformedCbor(path, "Unterminated indefinite array"))
        if (buf(pos) & 0xff) == 0xff then
          pos += 1
          done = true
        else
          bld += readValueUnsafe(path.index(idx), depth + 1)
          idx += 1
      bld.result()
    else
      val n   = checkLenUnsafe(readUnsignedArgUnsafe(ai, path), path)
      val bld = Vector.newBuilder[SurrealValue]
      var i   = 0
      while i < n do
        bld += readValueUnsafe(path.index(i), depth + 1)
        i += 1
      bld.result()

  private def readMapItemsUnsafe(ai: Int, path: FieldPath, depth: Int): Vector[(String, SurrealValue)] =
    checkDepth(depth, path)
    val seen              = mutable.HashSet.empty[String]
    val bld               = Vector.newBuilder[(String, SurrealValue)]
    def readEntry(): Unit =
      val k = readMapKeyUnsafe(path)
      if !seen.add(k)
      then fail(DecodingError.DuplicateKey(path, k))
      val v = readValueUnsafe(path.field(k), depth + 1)
      bld += (k -> v)
    if ai == 31 then
      var done = false
      while !done do
        if pos >= limit
        then fail(DecodingError.MalformedCbor(path, "Unterminated indefinite map"))
        if (buf(pos) & 0xff) == 0xff then
          pos += 1
          done = true
        else readEntry()
    else
      val n = checkLenUnsafe(readUnsignedArgUnsafe(ai, path), path)
      var i = 0
      while i < n do
        readEntry()
        i += 1
    bld.result()

  private def readValueUnsafe(path: FieldPath, depth: Int): SurrealValue =
    checkDepth(depth, path)
    val b  = readByteUnsafe(path)
    val m  = b >>> 5
    val ai = b & 0x1f
    m match
      case 0 =>
        val arg = readUnsignedArgUnsafe(ai, path)
        if arg < 0L
        then fail(DecodingError.NumericOverflow(path, java.lang.Long.toUnsignedString(arg), "i64"))
        SurrealValue.Int64(arg)
      case 1 =>
        val arg = readUnsignedArgUnsafe(ai, path)
        if arg < 0L
        then fail(DecodingError.NumericOverflow(path, s"-${new BigInteger(java.lang.Long.toUnsignedString(arg)).add(BigInteger.ONE)}", "i64"))
        SurrealValue.Int64(-1L - arg)
      case 2 => SurrealValue.Bytes(readBytesItemUnsafe(ai, path))
      case 3 => SurrealValue.Str(readTextItemUnsafe(ai, path))
      case 4 => SurrealValue.Arr(readArrayItemsUnsafe(ai, path, depth + 1))
      case 5 => SurrealValue.Obj(readMapItemsUnsafe(ai, path, depth + 1))
      case 6 => readTagValueUnsafe(readUnsignedArgUnsafe(ai, path), path, depth + 1)
      case 7 =>
        ai match
          case 20           => SurrealValue.Bool(false)
          case 21           => SurrealValue.Bool(true)
          case 22           => SurrealValue.NullVal
          case 25 | 26 | 27 => SurrealValue.Float64(readFloatPayloadUnsafe(ai, path))
          case other        => fail(DecodingError.MalformedCbor(path, s"Unsupported simple value: $other"))
  end readValueUnsafe

  private def readTagValueUnsafe(tag: Long, path: FieldPath, depth: Int): SurrealValue =
    tag match
      case 6L                                      =>
        val b = readByteUnsafe(path)
        if b != 0xf6
        then fail(DecodingError.MalformedCbor(path, s"Tag 6 requires CBOR null, got 0x${b.toHexString}"))
        SurrealValue.NoneVal
      case 7L                                      =>
        val b = readByteUnsafe(path)
        if (b >>> 5) != 3
        then fail(DecodingError.MalformedCbor(path, "Tag 7 requires text"))
        SurrealValue.Table(readTextItemUnsafe(b & 0x1f, path))
      case 8L                                      =>
        readRecordValuePayloadUnsafe(path)
      case 10L                                     =>
        val b   = readByteUnsafe(path)
        if (b >>> 5) != 3
        then fail(DecodingError.MalformedCbor(path, "Tag 10 requires text"))
        val dec = SurrealDecimal.parse(readTextItemUnsafe(b & 0x1f, path)).fold(msg => fail(DecodingError.ValidationFailed(path, msg)), identity)
        SurrealValue.Decimal(dec)
      case 12L                                     =>
        val n   = readRawArrayLenUnsafe(path)
        if n != 2
        then fail(DecodingError.MalformedCbor(path, s"Tag 12 requires 2-element array, got $n"))
        val sec = readRawSignedLongUnsafe(path)
        val ns  = readRawUnsignedBigIntUnsafe(path)
        if ns > 999999999
        then fail(DecodingError.ValidationFailed(path, s"Datetime nanos out of range: $ns"))
        if sec < CborValidation.MinChronoSec || sec > CborValidation.MaxChronoSec
        then fail(DecodingError.ValidationFailed(path, s"Datetime seconds out of range: $sec"))
        SurrealValue.Datetime(sec, ns.toInt)
      case 14L                                     =>
        val n   = readRawArrayLenUnsafe(path)
        val dur =
          n match
            case 0 => Right(SurrealDuration.Zero)
            case 1 => SurrealDuration.from(readRawUnsignedBigIntUnsafe(path), 0)
            case 2 =>
              val sec = readRawUnsignedBigIntUnsafe(path)
              val ns  = readRawUnsignedBigIntUnsafe(path)
              if ns > 999999999
              then Left(s"Duration nanos out of range: $ns")
              else SurrealDuration.from(sec, ns.toInt)
            case _ => Left(s"Tag 14 requires 0..2 elements, got $n")
        SurrealValue.Duration(dur.fold(msg => fail(DecodingError.ValidationFailed(path, msg)), identity))
      case 37L                                     =>
        SurrealValue.Uuid(readUuidPayloadUnsafe(path))
      case 49L                                     =>
        val n = readRawArrayLenUnsafe(path)
        if n != 2
        then fail(DecodingError.MalformedCbor(path, s"Tag 49 requires 2 elements, got $n"))
        SurrealValue.Range(readBoundUnsafe(path, depth + 1), readBoundUnsafe(path, depth + 1))
      case 55L                                     =>
        val n      = readRawArrayLenUnsafe(path)
        if n != 2
        then fail(DecodingError.MalformedCbor(path, s"Tag 55 requires 2 elements, got $n"))
        val bucket = readStringUnsafe(path)
        val key    = readStringUnsafe(path)
        SurrealValue.File(FileRef(bucket, key))
      case 56L                                     =>
        val b = readByteUnsafe(path)
        if (b >>> 5) != 4
        then fail(DecodingError.MalformedCbor(path, "Tag 56 requires array"))
        SurrealValue.SetVal(readArrayItemsUnsafe(b & 0x1f, path, depth + 1).distinct)
      case 88L | 89L | 90L | 91L | 92L | 93L | 94L =>
        SurrealValue.Geom(readGeometryPayloadUnsafe(tag.toInt, path, depth + 1))
      case 100L                                    =>
        requireCbor2Unsafe(100L, path)
        val d = readRawSignedLongUnsafe(path)
        if d < Int.MinValue || d > Int.MaxValue
        then fail(DecodingError.ValidationFailed(path, s"Date out of range: $d"))
        SurrealValue.PlainDate(SurrealDate.fromEpochDay(d.toInt).fold(msg => fail(DecodingError.ValidationFailed(path, msg)), identity))
      case 180L                                    =>
        requireCbor2Unsafe(180L, path)
        val n = readRawSignedLongUnsafe(path)
        if n < Byte.MinValue || n > Byte.MaxValue
        then fail(DecodingError.NumericOverflow(path, n.toString, "i8"))
        SurrealValue.I8(n.toByte)
      case 181L                                    =>
        requireCbor2Unsafe(181L, path)
        val n = readRawUnsignedBigIntUnsafe(path)
        if n > 255
        then fail(DecodingError.NumericOverflow(path, n.toString, "u8"))
        SurrealValue.U8(U8.unsafe(n.toInt))
      case 182L                                    =>
        requireCbor2Unsafe(182L, path)
        val n = readRawSignedLongUnsafe(path)
        if n < Short.MinValue || n > Short.MaxValue
        then fail(DecodingError.NumericOverflow(path, n.toString, "i16"))
        SurrealValue.I16(n.toShort)
      case 183L                                    =>
        requireCbor2Unsafe(183L, path)
        val n = readRawUnsignedBigIntUnsafe(path)
        if n > 65535
        then fail(DecodingError.NumericOverflow(path, n.toString, "u16"))
        SurrealValue.U16(U16.unsafe(n.toInt))
      case 184L                                    =>
        requireCbor2Unsafe(184L, path)
        val n = readRawSignedLongUnsafe(path)
        if n < Int.MinValue || n > Int.MaxValue
        then fail(DecodingError.NumericOverflow(path, n.toString, "i32"))
        SurrealValue.I32(n.toInt)
      case 185L                                    =>
        requireCbor2Unsafe(185L, path)
        val n = readRawUnsignedBigIntUnsafe(path)
        if n > 4294967295L
        then fail(DecodingError.NumericOverflow(path, n.toString, "u32"))
        SurrealValue.U32(U32.unsafe(n.toLong))
      case 186L                                    =>
        requireCbor2Unsafe(186L, path)
        SurrealValue.U64(U64.unsafe(readRawUnsignedBigIntUnsafe(path)))
      case 187L                                    =>
        requireCbor2Unsafe(187L, path)
        val d   = readRawFloatUnsafe(path)
        val f   = CborValidation.doubleToFloatExact(d).getOrElse(fail(DecodingError.ValidationFailed(path, s"Not an exact f16: $d")))
        val f16 = F16.from(f).fold(msg => fail(DecodingError.ValidationFailed(path, msg)), identity)
        SurrealValue.F16(f16)
      case 188L                                    =>
        requireCbor2Unsafe(188L, path)
        val d = readRawFloatUnsafe(path)
        val f = CborValidation.doubleToFloatExact(d).getOrElse(fail(DecodingError.ValidationFailed(path, s"Not an exact f32: $d")))
        SurrealValue.F32(f)
      case 189L                                    =>
        requireCbor2Unsafe(189L, path)
        val ns = readRawUnsignedBigIntUnsafe(path)
        if ns > CborValidation.MaxTimeNanos
        then fail(DecodingError.ValidationFailed(path, s"Time nanos out of range: $ns"))
        SurrealValue.PlainTime(SurrealTime.unsafe(ns.toLong))
      case 190L                                    =>
        requireCbor2Unsafe(190L, path)
        val n   = readRawArrayLenUnsafe(path)
        if n != 2
        then fail(DecodingError.MalformedCbor(path, s"Tag 190 requires 2 elements, got $n"))
        val sec = readRawSignedLongUnsafe(path)
        val ns  = readRawUnsignedBigIntUnsafe(path)
        if ns > 999999999
        then fail(DecodingError.ValidationFailed(path, s"Timestamp nanos out of range: $ns"))
        val ts  = SurrealTimestamp.fromEpochParts(sec, ns.toInt).fold(msg => fail(DecodingError.ValidationFailed(path, msg)), identity)
        SurrealValue.Timestamp(ts)
      case 191L                                    =>
        requireCbor2Unsafe(191L, path)
        val n      = readRawArrayLenUnsafe(path)
        if n != 3
        then fail(DecodingError.MalformedCbor(path, s"Tag 191 requires 3 elements, got $n"))
        val months = readRawSignedLongUnsafe(path)
        val days   = readRawSignedLongUnsafe(path)
        val micros = readRawSignedLongUnsafe(path)
        if months < Int.MinValue || months > Int.MaxValue
        then fail(DecodingError.NumericOverflow(path, months.toString, "i32"))
        if days < Int.MinValue || days > Int.MaxValue
        then fail(DecodingError.NumericOverflow(path, days.toString, "i32"))
        SurrealValue.Interval(SurrealInterval(months.toInt, days.toInt, micros))
      case 192L                                    =>
        requireCbor2Unsafe(192L, path)
        val b  = readByteUnsafe(path)
        if (b >>> 5) != 3
        then fail(DecodingError.MalformedCbor(path, "Tag 192 requires text"))
        val bd = SurrealBigDecimal.parse(readTextItemUnsafe(b & 0x1f, path)).fold(msg => fail(DecodingError.ValidationFailed(path, msg)), identity)
        SurrealValue.BigDecimalVal(bd)
      case 193L                                    =>
        requireCbor2Unsafe(193L, path)
        val b = readByteUnsafe(path)
        if (b >>> 5) != 3
        then fail(DecodingError.MalformedCbor(path, "Tag 193 requires text"))
        SurrealValue.Regex(SurrealRegex(readTextItemUnsafe(b & 0x1f, path)))
      case other                                   =>
        skipValueUnsafe(path, depth + 1)
        fail(DecodingError.UnknownTag(path, other))
  end readTagValueUnsafe

  private def readStringUnsafe(path: FieldPath): String =
    val b = readByteUnsafe(path)
    if (b >>> 5) != 3
    then fail(DecodingError.MalformedCbor(path, s"Expected text string, got ${majorName(b >>> 5, b & 0x1f)}"))
    readTextItemUnsafe(b & 0x1f, path)

  private def readBoundUnsafe(path: FieldPath, depth: Int): Bound[SurrealValue] =
    val b  = readByteUnsafe(path)
    val m  = b >>> 5
    val ai = b & 0x1f
    if m == 7 && ai == 22 then Bound.Unbounded
    else if m == 6 then
      readUnsignedArgUnsafe(ai, path) match
        case 50L => Bound.Included(readValueUnsafe(path, depth + 1))
        case 51L => Bound.Excluded(readValueUnsafe(path, depth + 1))
        case t   => fail(DecodingError.MalformedCbor(path, s"Expected bound tag 50/51, got $t"))
    else fail(DecodingError.MalformedCbor(path, "Expected bound tag 50/51 or null"))

  private def readNumberAsDoubleUnsafe(path: FieldPath, depth: Int): Double =
    readValueUnsafe(path, depth + 1) match
      case SurrealValue.Float64(d) => d
      case SurrealValue.Int64(n)   => n.toDouble
      case SurrealValue.Decimal(s) => s.raw.toDouble
      case SurrealValue.I8(n)      => n.toDouble
      case SurrealValue.U8(n)      => n.value.toDouble
      case SurrealValue.I16(n)     => n.toDouble
      case SurrealValue.U16(n)     => n.value.toDouble
      case SurrealValue.I32(n)     => n.toDouble
      case SurrealValue.U32(n)     => n.value.toDouble
      case SurrealValue.U64(n)     => n.value.toDouble
      case SurrealValue.F16(f)     => f.value.toDouble
      case SurrealValue.F32(f)     => f.toDouble
      case other                   => fail(DecodingError.TypeMismatch(path, "coordinate number", other.typeName))

  private def readGeometryPayloadUnsafe(tag: Int, path: FieldPath, depth: Int): Geometry =
    tag match
      case 88    =>
        val n = readRawArrayLenUnsafe(path)
        if n != 2
        then fail(DecodingError.MalformedCbor(path, s"Point requires 2 coordinates, got $n"))
        Geometry.Point(readNumberAsDoubleUnsafe(path, depth + 1), readNumberAsDoubleUnsafe(path, depth + 1))
      case 89    =>
        val b   = readByteUnsafe(path)
        if (b >>> 5) != 4
        then fail(DecodingError.MalformedCbor(path, "Line requires array"))
        val pts = readArrayItemsUnsafe(b & 0x1f, path, depth + 1).map {
          case SurrealValue.Geom(p: Geometry.Point) => p
          case other                                => fail(DecodingError.TypeMismatch(path, "Point", other.typeName))
        }
        Geometry.Line(pts)
      case 90    =>
        val b                            = readByteUnsafe(path)
        if (b >>> 5) != 4
        then fail(DecodingError.MalformedCbor(path, "Polygon requires array"))
        val rings: Vector[Geometry.Line] = readArrayItemsUnsafe(b & 0x1f, path, depth + 1).map {
          case SurrealValue.Geom(Geometry.Line(pts)) =>
            val closed =
              if pts.nonEmpty && pts.head != pts.last
              then pts :+ pts.head
              else pts
            Geometry.Line(closed)
          case other                                 =>
            fail(DecodingError.TypeMismatch(path, "Line", other.typeName))
        }
        if rings.isEmpty
        then fail(DecodingError.MalformedCbor(path, "Polygon must have an exterior ring"))
        Geometry.Polygon(rings.head, rings.tail)
      case 91    =>
        val b   = readByteUnsafe(path)
        if (b >>> 5) != 4
        then fail(DecodingError.MalformedCbor(path, "MultiPoint requires array"))
        val pts = readArrayItemsUnsafe(b & 0x1f, path, depth + 1).map {
          case SurrealValue.Geom(p: Geometry.Point) => p
          case other                                => fail(DecodingError.TypeMismatch(path, "Point", other.typeName))
        }
        Geometry.MultiPoint(pts)
      case 92    =>
        val b     = readByteUnsafe(path)
        if (b >>> 5) != 4
        then fail(DecodingError.MalformedCbor(path, "MultiLine requires array"))
        val lines = readArrayItemsUnsafe(b & 0x1f, path, depth + 1).map {
          case SurrealValue.Geom(l: Geometry.Line) => l
          case other                               => fail(DecodingError.TypeMismatch(path, "Line", other.typeName))
        }
        Geometry.MultiLine(lines)
      case 93    =>
        val b     = readByteUnsafe(path)
        if (b >>> 5) != 4
        then fail(DecodingError.MalformedCbor(path, "MultiPolygon requires array"))
        val polys = readArrayItemsUnsafe(b & 0x1f, path, depth + 1).map {
          case SurrealValue.Geom(p: Geometry.Polygon) => p
          case other                                  => fail(DecodingError.TypeMismatch(path, "Polygon", other.typeName))
        }
        Geometry.MultiPolygon(polys)
      case 94    =>
        val b     = readByteUnsafe(path)
        if (b >>> 5) != 4
        then fail(DecodingError.MalformedCbor(path, "GeometryCollection requires array"))
        val geoms = readArrayItemsUnsafe(b & 0x1f, path, depth + 1).map {
          case SurrealValue.Geom(g) => g
          case other                => fail(DecodingError.TypeMismatch(path, "Geometry", other.typeName))
        }
        Geometry.Collection(geoms)
      case other =>
        fail(DecodingError.UnknownTag(path, other.toLong))
  end readGeometryPayloadUnsafe

  private def skipValueUnsafe(path: FieldPath, depth: Int): Unit =
    checkDepth(depth, path)
    val b  = readByteUnsafe(path)
    val m  = b >>> 5
    val ai = b & 0x1f
    m match
      case 0 | 1 =>
        readUnsignedArgUnsafe(ai, path): Unit
      case 2     =>
        if ai == 31 then
          var done = false
          while !done do
            val cb = readByteUnsafe(path)
            if cb == 0xff then done = true
            else
              val cm = cb >>> 5
              val ca = cb & 0x1f
              if cm != 2 || ca == 31
              then fail(DecodingError.MalformedCbor(path, "Invalid indefinite bytes chunk"))
              val n  = checkLenUnsafe(readUnsignedArgUnsafe(ca, path), path)
              skipRawBytesUnsafe(n, path)
        else skipRawBytesUnsafe(checkLenUnsafe(readUnsignedArgUnsafe(ai, path), path), path)
      case 3     =>
        if ai == 31 then
          var done = false
          while !done do
            val cb = readByteUnsafe(path)
            if cb == 0xff then done = true
            else
              val cm = cb >>> 5
              val ca = cb & 0x1f
              if cm != 3 || ca == 31
              then fail(DecodingError.MalformedCbor(path, "Invalid indefinite text chunk"))
              val n  = checkLenUnsafe(readUnsignedArgUnsafe(ca, path), path)
              skipRawBytesUnsafe(n, path)
        else skipRawBytesUnsafe(checkLenUnsafe(readUnsignedArgUnsafe(ai, path), path), path)
      case 4     =>
        if ai == 31 then
          var done = false
          while !done do
            if pos >= limit
            then fail(DecodingError.MalformedCbor(path, "Unterminated indefinite array"))
            if (buf(pos) & 0xff) == 0xff then
              pos += 1
              done = true
            else skipValueUnsafe(path, depth + 1)
        else
          val n = checkLenUnsafe(readUnsignedArgUnsafe(ai, path), path)
          var i = 0
          while i < n do
            skipValueUnsafe(path, depth + 1)
            i += 1
      case 5     =>
        if ai == 31 then
          var done = false
          while !done do
            if pos >= limit
            then fail(DecodingError.MalformedCbor(path, "Unterminated indefinite map"))
            if (buf(pos) & 0xff) == 0xff then
              pos += 1
              done = true
            else
              skipValueUnsafe(path, depth + 1)
              skipValueUnsafe(path, depth + 1)
        else
          val n = checkLenUnsafe(readUnsignedArgUnsafe(ai, path), path)
          var i = 0
          while i < n do
            skipValueUnsafe(path, depth + 1)
            skipValueUnsafe(path, depth + 1)
            i += 1
      case 6     =>
        readUnsignedArgUnsafe(ai, path): Unit
        skipValueUnsafe(path, depth + 1)
      case 7     =>
        ai match
          case 20 | 21 | 22 | 23 => ()
          case 24                => readByteUnsafe(path): Unit
          case 25                => skipRawBytesUnsafe(2, path)
          case 26                => skipRawBytesUnsafe(4, path)
          case 27                => skipRawBytesUnsafe(8, path)
          case other             => fail(DecodingError.MalformedCbor(path, s"Unsupported simple value: $other"))
  end skipValueUnsafe

  private def skipRawBytesUnsafe(count: Int, path: FieldPath): Unit =
    if count < 0 || count > limit - pos
    then fail(DecodingError.MalformedCbor(path, s"Truncated CBOR bytes: need $count"))
    pos += count

  private def majorName(major: Int, ai: Int): String =
    major match
      case 0 | 1 => "int"
      case 2     => "bytes"
      case 3     => "string"
      case 4     => "array"
      case 5     => "object"
      case 6     => "tag"
      case 7     =>
        ai match
          case 20 | 21      => "bool"
          case 22           => "null"
          case 25 | 26 | 27 => "float"
          case _            => s"simple($ai)"
      case _     => "unknown"

object CborReader:
  val MaxNestingDepth: Int = 128

  private val Ints: VarHandle  = MethodHandles.byteArrayViewVarHandle(classOf[Array[Int]], ByteOrder.BIG_ENDIAN)
  private val Longs: VarHandle = MethodHandles.byteArrayViewVarHandle(classOf[Array[Long]], ByteOrder.BIG_ENDIAN)

  private final class ReadFailure(val error: DecodingError) extends RuntimeException(null, null, false, false)

  private def isKnownTag(tag: Long): Boolean =
    tag match
      case 6L | 7L | 8L | 10L | 12L | 14L | 37L | 49L | 50L | 51L | 55L | 56L | 88L | 89L | 90L | 91L | 92L | 93L | 94L | 100L | 180L | 181L | 182L | 183L | 184L | 185L |
          186L | 187L | 188L | 189L | 190L | 191L | 192L | 193L =>
        true
      case _ => false

  private def tagName(tag: Long): String =
    tag match
      case 6L                                      => "none"
      case 7L                                      => "table"
      case 8L                                      => "record"
      case 10L                                     => "decimal"
      case 12L                                     => "datetime"
      case 14L                                     => "duration"
      case 37L                                     => "uuid"
      case 49L                                     => "range"
      case 50L | 51L                               => "bound"
      case 55L                                     => "file"
      case 56L                                     => "set"
      case 88L | 89L | 90L | 91L | 92L | 93L | 94L => "geometry"
      case 100L                                    => "date"
      case 180L                                    => "i8"
      case 181L                                    => "u8"
      case 182L                                    => "i16"
      case 183L                                    => "u16"
      case 184L                                    => "i32"
      case 185L                                    => "u32"
      case 186L                                    => "u64"
      case 187L                                    => "f16"
      case 188L                                    => "f32"
      case 189L                                    => "time"
      case 190L                                    => "timestamp"
      case 191L                                    => "interval"
      case 192L                                    => "bigdecimal"
      case 193L                                    => "regex"
      case other                                   => s"tag($other)"

  def extractTopLevelId(bytes: Array[Byte], length: Int): Option[SurrealValue] =
    val reader = new CborReader(bytes, math.min(length, bytes.length), true)
    reader.readMapHeader(FieldPath.Root) match
      case Left(_)      => None
      case Right(count) =>
        var remaining = count
        var found     = Option.empty[SurrealValue]
        var continue  = true
        while continue && found.isEmpty do
          if count < 0 then
            if reader.isBreak then continue = false
          else if remaining <= 0 then continue = false
          if continue then
            reader.readMapKey(FieldPath.Root) match
              case Left(_)      =>
                continue = false
              case Right("id")  =>
                reader.readValue(FieldPath.Root.field("id")) match
                  case Right(idVal) => found = Some(idVal)
                  case Left(_)      => continue = false
              case Right(other) =>
                reader.skipValue(FieldPath.Root.field(other)) match
                  case Right(_) =>
                    if count >= 0
                    then remaining -= 1
                  case Left(_)  =>
                    continue = false
        found
  end extractTopLevelId
