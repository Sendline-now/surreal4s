package surreal4s.codec

import java.math.BigInteger
import java.nio.ByteOrder
import java.lang.invoke.{MethodHandles, VarHandle}
import java.util.{Arrays, UUID}
import java.nio.charset.StandardCharsets
import java.time.{Instant, LocalDate, LocalDateTime, LocalTime, ZoneOffset}

import surreal4s.*
import surreal4s.codec.internal.CborValidation

final class CborWriter(initialCapacity: Int = 128, val cbor2: Boolean = true):
  private var buf = new Array[Byte](math.max(16, initialCapacity))
  private var len = 0

  private def grow(need: Int): Unit =
    if len + need > buf.length then
      var next = buf.length << 1
      while next < len + need do next <<= 1
      buf = Arrays.copyOf(buf, next)

  private def writeRawByte(b: Int): Unit =
    grow(1)
    buf(len) = b.toByte
    len += 1

  private def writeRawBytes(src: Array[Byte], off: Int, count: Int): Unit =
    grow(count)
    System.arraycopy(src, off, buf, len, count)
    len += count

  def writeRawCbor(bytes: Array[Byte]): Unit =
    writeRawBytes(bytes, 0, bytes.length)

  def size: Int = len

  def toByteArray: Array[Byte] = Arrays.copyOf(buf, len)

  def writeHead(major: Int, arg: Long): Unit =
    val hi = major << 5
    if java.lang.Long.compareUnsigned(arg, 24L) < 0 then writeRawByte(hi | arg.toInt)
    else if java.lang.Long.compareUnsigned(arg, 0x100L) < 0 then
      grow(2)
      buf(len) = (hi | 24).toByte
      buf(len + 1) = (arg & 0xffL).toByte
      len += 2
    else if java.lang.Long.compareUnsigned(arg, 0x10000L) < 0 then
      grow(3)
      buf(len) = (hi | 25).toByte
      buf(len + 1) = ((arg >>> 8) & 0xffL).toByte
      buf(len + 2) = (arg & 0xffL).toByte
      len += 3
    else if java.lang.Long.compareUnsigned(arg, 0x100000000L) < 0 then
      grow(5)
      buf(len) = (hi | 26).toByte
      buf(len + 1) = ((arg >>> 24) & 0xffL).toByte
      buf(len + 2) = ((arg >>> 16) & 0xffL).toByte
      buf(len + 3) = ((arg >>> 8) & 0xffL).toByte
      buf(len + 4) = (arg & 0xffL).toByte
      len += 5
    else
      grow(9)
      buf(len) = (hi | 27).toByte
      var i = 0
      while i < 8 do
        buf(len + 1 + i) = ((arg >>> (56 - i * 8)) & 0xffL).toByte
        i += 1
      len += 9
  end writeHead

  def writeTag(tag: Long): Unit = writeHead(6, tag)

  def writeArrayHeader(count: Int): Unit = writeHead(4, count.toLong)

  def writeMapHeader(count: Int): Unit = writeHead(5, count.toLong)

  private[codec] def setSmallMapHeader(position: Int, count: Int): Unit = buf(position) = (0xa0 | count).toByte

  def writeNone(): Unit =
    grow(2)
    buf(len) = 0xc6.toByte
    buf(len + 1) = 0xf6.toByte
    len += 2

  def writeNull(): Unit = writeRawByte(0xf6)

  def writeBoolean(value: Boolean): Unit =
    writeRawByte(if value then 0xf5 else 0xf4)

  def writeInt64(value: Long): Unit =
    if value >= 0L
    then writeHead(0, value)
    else writeHead(1, -1L - value)

  def writeUnsigned(value: Long): Unit =
    writeHead(0, value)

  def writeU64Raw(value: BigInteger): Unit =
    if value.signum() < 0 || value.compareTo(CborValidation.MaxU64) > 0
    then throw new IllegalArgumentException(s"u64 out of range: $value")
    writeHead(0, value.longValue())

  def writeFloat64(value: Double): Unit =
    if java.lang.Double.isNaN(value) then
      grow(3)
      buf(len) = 0xf9.toByte
      buf(len + 1) = 0x7e.toByte
      buf(len + 2) = 0x00.toByte
      len += 3
    else
      val single = value.toFloat
      val bits   = java.lang.Double.doubleToRawLongBits(value)
      if java.lang.Double.doubleToRawLongBits(single.toDouble) != bits then
        grow(9)
        buf(len) = 0xfb.toByte
        CborWriter.Longs.set(buf, len + 1, bits)
        len += 9
      else
        val half = CborValidation.halfBits(single)
        if half >= 0 then
          grow(3)
          buf(len) = 0xf9.toByte
          buf(len + 1) = (half >>> 8).toByte
          buf(len + 2) = half.toByte
          len += 3
        else
          grow(5)
          buf(len) = 0xfa.toByte
          CborWriter.Ints.set(buf, len + 1, java.lang.Float.floatToRawIntBits(single))
          len += 5
  end writeFloat64

  def writeI8(value: Byte): Unit =
    if cbor2 then
      writeTag(180L)
      writeInt64(value.toLong)
    else writeInt64(value.toLong)

  def writeU8(value: U8): Unit =
    if cbor2 then
      writeTag(181L)
      writeUnsigned(value.value.toLong)
    else writeInt64(value.value.toLong)

  def writeI16(value: Short): Unit =
    if cbor2 then
      writeTag(182L)
      writeInt64(value.toLong)
    else writeInt64(value.toLong)

  def writeU16(value: U16): Unit =
    if cbor2 then
      writeTag(183L)
      writeUnsigned(value.value.toLong)
    else writeInt64(value.value.toLong)

  def writeI32(value: Int): Unit =
    if cbor2 then
      writeTag(184L)
      writeInt64(value.toLong)
    else writeInt64(value.toLong)

  def writeU32(value: U32): Unit =
    if cbor2 then
      writeTag(185L)
      writeUnsigned(value.value)
    else writeInt64(value.value)

  def writeU64(value: U64): Unit =
    val bi = value.toBigInteger
    if cbor2 then
      writeTag(186L)
      writeU64Raw(bi)
    else if bi.compareTo(BigInteger.valueOf(Long.MaxValue)) <= 0 then writeInt64(bi.longValue())
    else
      writeTag(10L)
      writeText(bi.toString)

  def writeF16(value: F16): Unit =
    if cbor2 then
      writeTag(187L)
      writeFloat64(value.value.toDouble)
    else writeFloat64(value.value.toDouble)

  def writeF32(value: Float): Unit =
    if cbor2 then
      writeTag(188L)
      writeFloat64(value.toDouble)
    else writeFloat64(value.toDouble)

  def writeDecimal(value: SurrealDecimal): Unit =
    writeTag(10L)
    writeText(value.raw)

  def writeBigDecimal(value: SurrealBigDecimal): Unit =
    if cbor2 then
      writeTag(192L)
      writeText(value.raw)
    else writeText(value.raw)

  def writeText(value: String): Unit =
    val n     = value.length
    val start = len
    writeHead(3, n.toLong)
    grow(n)
    val out   = buf
    val from  = len
    var seen  = 0
    var i     = 0
    while i < n do
      val ch = value.charAt(i)
      seen |= ch
      out(from + i) = ch.toByte
      i += 1
    if seen < 0x80 then len += n
    else
      len = start
      var j       = 0
      while j < n do
        val ch = value.charAt(j)
        if Character.isHighSurrogate(ch) then
          if j + 1 >= n || !Character.isLowSurrogate(value.charAt(j + 1))
          then throw new IllegalArgumentException(s"Invalid UTF-16 string: unpaired high surrogate at index $j")
          j += 2
        else if Character.isLowSurrogate(ch) then throw new IllegalArgumentException(s"Invalid UTF-16 string: unpaired low surrogate at index $j")
        else j += 1
      val encoded = value.getBytes(StandardCharsets.UTF_8)
      writeHead(3, encoded.length.toLong)
      writeRawBytes(encoded, 0, encoded.length)

  def writeBytes(value: Array[Byte]): Unit =
    writeHead(2, value.length.toLong)
    writeRawBytes(value, 0, value.length)

  def writeDatetime(seconds: Long, nanos: Int): Unit =
    writeTag(12L)
    writeArrayHeader(2)
    writeInt64(seconds)
    writeUnsigned(nanos.toLong)

  def writeInstant(value: Instant): Unit =
    writeDatetime(value.getEpochSecond, value.getNano)

  def writeDuration(value: SurrealDuration): Unit =
    writeTag(14L)
    val sec = value.seconds.bigInteger
    if sec.signum() == 0 && value.nanos == 0 then writeArrayHeader(0)
    else if value.nanos == 0 then
      writeArrayHeader(1)
      writeU64Raw(sec)
    else
      writeArrayHeader(2)
      writeU64Raw(sec)
      writeUnsigned(value.nanos.toLong)

  def writeDate(value: SurrealDate): Unit =
    val days = value.toEpochDay
    if cbor2 then
      writeTag(100L)
      writeInt64(days.toLong)
    else writeDatetime(days.toLong * 86400L, 0)

  def writeLocalDate(value: LocalDate): Unit =
    val days = value.toEpochDay
    if cbor2 then
      writeTag(100L)
      writeInt64(days)
    else writeDatetime(days * 86400L, 0)

  def writeTime(value: SurrealTime): Unit =
    val ns = value.nanoOfDay
    if cbor2 then
      writeTag(189L)
      writeUnsigned(ns)
    else writeDuration(SurrealDuration.unsafe(BigInt(ns / 1000000000L), (ns % 1000000000L).toInt))

  def writeLocalTime(value: LocalTime): Unit =
    writeTime(SurrealTime.fromLocalTime(value))

  def writeTimestamp(value: SurrealTimestamp): Unit =
    val (sec, ns) = value.toEpochParts
    if cbor2 then
      writeTag(190L)
      writeArrayHeader(2)
      writeInt64(sec)
      writeUnsigned(ns.toLong)
    else writeDatetime(sec, ns)

  def writeLocalDateTime(value: LocalDateTime): Unit =
    val sec = value.toEpochSecond(ZoneOffset.UTC)
    val ns  = value.getNano
    if cbor2 then
      writeTag(190L)
      writeArrayHeader(2)
      writeInt64(sec)
      writeUnsigned(ns.toLong)
    else writeDatetime(sec, ns)

  def writeInterval(value: SurrealInterval): Unit =
    if cbor2 then
      writeTag(191L)
      writeArrayHeader(3)
      writeInt64(value.months.toLong)
      writeInt64(value.days.toLong)
      writeInt64(value.micros)
    else writeText(s"P${value.months}M${value.days}DT${value.micros}us")

  def writeUuid(value: UUID): Unit =
    writeTag(37L)
    writeBytes(CborValidation.uuidToBytes(value))

  def writeTable(name: String): Unit =
    writeTag(7L)
    writeText(name)

  def writeRecordId(table: String, key: RecordKey): Unit =
    writeRecordIdDepth(table, key, 0)

  def writeRecordRange(table: String, start: Bound[RecordKey], end: Bound[RecordKey]): Unit =
    writeRecordRangeDepth(table, start, end, 0)

  private def writeRecordIdDepth(table: String, key: RecordKey, depth: Int): Unit =
    writeTag(8L)
    writeArrayHeader(2)
    writeText(table)
    writeRecordKeyDepth(key, depth + 1)

  private def writeRecordRangeDepth(table: String, start: Bound[RecordKey], end: Bound[RecordKey], depth: Int): Unit =
    writeTag(8L)
    writeArrayHeader(2)
    writeText(table)
    writeTag(49L)
    writeArrayHeader(2)
    writeKeyBoundDepth(start, depth + 1)
    writeKeyBoundDepth(end, depth + 1)

  def writeRecordKey(key: RecordKey): Unit =
    writeRecordKeyDepth(key, 0)

  private def writeRecordKeyDepth(key: RecordKey, depth: Int): Unit =
    checkWriteDepth(depth)
    key match
      case RecordKey.Str(s)      => writeText(s)
      case RecordKey.Int64(n)    => writeInt64(n)
      case RecordKey.Uuid(u)     => writeUuid(u)
      case RecordKey.Arr(els)    =>
        writeArrayHeader(els.size)
        els.foreach(writeValueDepth(_, depth + 1))
      case RecordKey.Obj(fields) =>
        writeMapHeader(fields.size)
        fields.foreach { case (k, v) =>
          writeText(k)
          writeValueDepth(v, depth + 1)
        }

  private def writeKeyBoundDepth(bound: Bound[RecordKey], depth: Int): Unit =
    bound match
      case Bound.Included(v) =>
        writeTag(50L)
        writeRecordKeyDepth(v, depth + 1)
      case Bound.Excluded(v) =>
        writeTag(51L)
        writeRecordKeyDepth(v, depth + 1)
      case Bound.Unbounded   =>
        writeNull()

  def writeBound[A](bound: Bound[A], writeElem: A => Unit): Unit =
    bound match
      case Bound.Included(v) =>
        writeTag(50L)
        writeElem(v)
      case Bound.Excluded(v) =>
        writeTag(51L)
        writeElem(v)
      case Bound.Unbounded   =>
        writeNull()

  def writeFileRef(value: FileRef): Unit =
    writeTag(55L)
    writeArrayHeader(2)
    writeText(value.bucket)
    writeText(value.key)

  def writeGeometry(value: Geometry): Unit =
    writeGeometryDepth(value, 0)

  private def writeGeometryDepth(value: Geometry, depth: Int): Unit =
    checkWriteDepth(depth)
    value match
      case Geometry.Point(x, y)         =>
        writeTag(88L)
        writeArrayHeader(2)
        writeFloat64(x)
        writeFloat64(y)
      case Geometry.Line(pts)           =>
        writeTag(89L)
        writeArrayHeader(pts.size)
        pts.foreach(writeGeometryDepth(_, depth + 1))
      case Geometry.Polygon(ext, ints)  =>
        writeTag(90L)
        writeArrayHeader(1 + ints.size)
        writeGeometryDepth(ext, depth + 1)
        ints.foreach(writeGeometryDepth(_, depth + 1))
      case Geometry.MultiPoint(pts)     =>
        writeTag(91L)
        writeArrayHeader(pts.size)
        pts.foreach(writeGeometryDepth(_, depth + 1))
      case Geometry.MultiLine(lines)    =>
        writeTag(92L)
        writeArrayHeader(lines.size)
        lines.foreach(writeGeometryDepth(_, depth + 1))
      case Geometry.MultiPolygon(polys) =>
        writeTag(93L)
        writeArrayHeader(polys.size)
        polys.foreach(writeGeometryDepth(_, depth + 1))
      case Geometry.Collection(geoms)   =>
        writeTag(94L)
        writeArrayHeader(geoms.size)
        geoms.foreach(writeGeometryDepth(_, depth + 1))

  def writeRegex(value: SurrealRegex): Unit =
    if !cbor2
    then throw new IllegalArgumentException("Regex cannot be encoded in plain cbor")
    writeTag(193L)
    writeText(value.pattern)

  def writeValue(value: SurrealValue): Unit =
    writeValueDepth(value, 0)

  private def checkWriteDepth(depth: Int): Unit =
    if depth > CborWriter.MaxNestingDepth
    then throw new IllegalArgumentException(s"Maximum CBOR nesting depth ${CborWriter.MaxNestingDepth} exceeded")

  private def writeValueDepth(value: SurrealValue, depth: Int): Unit =
    checkWriteDepth(depth)
    value match
      case SurrealValue.NoneVal                 => writeNone()
      case SurrealValue.NullVal                 => writeNull()
      case SurrealValue.Bool(b)                 => writeBoolean(b)
      case SurrealValue.Int64(n)                => writeInt64(n)
      case SurrealValue.Float64(d)              => writeFloat64(d)
      case SurrealValue.I8(n)                   => writeI8(n)
      case SurrealValue.U8(n)                   => writeU8(n)
      case SurrealValue.I16(n)                  => writeI16(n)
      case SurrealValue.U16(n)                  => writeU16(n)
      case SurrealValue.I32(n)                  => writeI32(n)
      case SurrealValue.U32(n)                  => writeU32(n)
      case SurrealValue.U64(n)                  => writeU64(n)
      case SurrealValue.F16(f)                  => writeF16(f)
      case SurrealValue.F32(f)                  => writeF32(f)
      case SurrealValue.Decimal(d)              => writeDecimal(d)
      case SurrealValue.BigDecimalVal(d)        => writeBigDecimal(d)
      case SurrealValue.Str(s)                  => writeText(s)
      case SurrealValue.Bytes(b)                => writeBytes(b)
      case SurrealValue.Datetime(s, ns)         => writeDatetime(s, ns)
      case SurrealValue.Duration(d)             => writeDuration(d)
      case SurrealValue.PlainDate(d)            => writeDate(d)
      case SurrealValue.PlainTime(t)            => writeTime(t)
      case SurrealValue.Timestamp(ts)           => writeTimestamp(ts)
      case SurrealValue.Interval(iv)            => writeInterval(iv)
      case SurrealValue.Uuid(u)                 => writeUuid(u)
      case SurrealValue.Table(t)                => writeTable(t)
      case SurrealValue.RecordIdVal(t, k)       => writeRecordIdDepth(t, k, depth)
      case SurrealValue.RecordRangeVal(t, s, e) => writeRecordRangeDepth(t, s, e, depth)
      case SurrealValue.Range(s, e)             =>
        writeTag(49L)
        writeArrayHeader(2)
        writeBound(s, writeValueDepth(_, depth + 1))
        writeBound(e, writeValueDepth(_, depth + 1))
      case SurrealValue.File(f)                 => writeFileRef(f)
      case SurrealValue.SetVal(els)             =>
        writeTag(56L)
        writeArrayHeader(els.size)
        els.foreach(writeValueDepth(_, depth + 1))
      case SurrealValue.Geom(g)                 => writeGeometryDepth(g, depth)
      case SurrealValue.Regex(r)                => writeRegex(r)
      case SurrealValue.Arr(els)                =>
        writeArrayHeader(els.size)
        els.foreach(writeValueDepth(_, depth + 1))
      case SurrealValue.Obj(fields)             =>
        writeMapHeader(fields.size)
        fields.foreach { case (k, v) =>
          writeText(k)
          writeValueDepth(v, depth + 1)
        }
  end writeValueDepth

object CborWriter:
  private val Ints: VarHandle  = MethodHandles.byteArrayViewVarHandle(classOf[Array[Int]], ByteOrder.BIG_ENDIAN)
  private val Longs: VarHandle = MethodHandles.byteArrayViewVarHandle(classOf[Array[Long]], ByteOrder.BIG_ENDIAN)

  val MaxNestingDepth: Int = 128
