package surreal4s.codec

import java.math.BigInteger
import java.time.{Instant, LocalDate, LocalDateTime, LocalTime, ZoneOffset}
import java.util.{Arrays, List as JList, Map as JMap, UUID}

import scala.compiletime.asMatchable

import org.yaml.snakeyaml.Yaml
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import surreal4s.*
import surreal4s.codec.internal.CborValidation

import scala.jdk.CollectionConverters.given

final class CborVectorsSpec extends AnyWordSpec, Matchers:

  "CborCodec" should {
    "pass every official vector in cbor.yaml under plain cbor mode with byte-exact canonical encoding" in {
      val (passed, canonicalExact, canonicalTotal) = CborVectorsSpec.runVectors("/vectors/cbor.yaml", cbor2 = false)
      passed shouldBe 204
      canonicalExact shouldBe canonicalTotal
    }

    "pass every official vector in cbor.yaml under cbor.2 mode with byte-exact canonical encoding" in {
      val (passed, canonicalExact, canonicalTotal) = CborVectorsSpec.runVectors("/vectors/cbor.yaml", cbor2 = true)
      passed shouldBe 167
      canonicalExact shouldBe canonicalTotal
    }

    "pass every official vector in cbor2.yaml under cbor.2 mode with byte-exact canonical encoding" in {
      val (passed, canonicalExact, canonicalTotal) = CborVectorsSpec.runVectors("/vectors/cbor2.yaml", cbor2 = true)
      passed shouldBe 94
      canonicalExact shouldBe canonicalTotal
    }
  }

object CborVectorsSpec:

  private def runVectors(resourcePath: String, cbor2: Boolean): (Int, Int, Int) =
    val stream         = getClass.getResourceAsStream(resourcePath)
    require(stream != null, s"Missing resource: $resourcePath")
    val doc            =
      try new Yaml().load[JMap[String, Any]](stream).asScala
      finally stream.close()
    val vecs           = doc("vectors").asInstanceOf[JList[JMap[String, Any]]].asScala
    var passed         = 0
    var exact          = 0
    var canonicalTotal = 0
    val failures       = Vector.newBuilder[String]

    for vMap <- vecs do
      val v          = vMap.asScala
      val name       = v("name").toString
      val kind       = v("kind").toString
      val formats    = v.get("formats").map(_.asInstanceOf[JList[String]].asScala.toSet)
      val applicable = formats match
        case None     => true
        case Some(fs) => if cbor2 then fs.contains("cbor.2") else fs.contains("cbor")
      if applicable then
        val cborHex = v("cbor").toString
        val bytes   = hexToBytes(cborHex)
        kind match
          case "canonical" =>
            canonicalTotal += 1
            val expected = parseTyped(v("value"))
            CborCodec.decodeValue(bytes, cbor2) match
              case Left(err)                                     =>
                failures += s"$name [decode failed]: ${err.message}"
              case Right(decoded) if !valueEq(decoded, expected) =>
                failures += s"$name [decode mismatch]: got $decoded expected $expected"
              case Right(_)                                      =>
                val reEncoded = CborCodec.encodeValue(expected, cbor2)
                CborCodec.decodeValue(reEncoded, cbor2) match
                  case Left(err)                           =>
                    failures += s"$name [roundtrip decode failed]: ${err.message}"
                  case Right(rt) if !valueEq(rt, expected) =>
                    failures += s"$name [roundtrip mismatch]: got $rt expected $expected"
                  case Right(_)                            =>
                    passed += 1
                    if bytesToHex(reEncoded) == cborHex
                    then exact += 1
          case "decode"    =>
            val expected = parseTyped(v("value"))
            CborCodec.decodeValue(bytes, cbor2) match
              case Left(err)                                     =>
                failures += s"$name [decode failed]: ${err.message}"
              case Right(decoded) if !valueEq(decoded, expected) =>
                failures += s"$name [decode mismatch]: got $decoded expected $expected"
              case Right(_)                                      =>
                passed += 1
          case "reject"    =>
            CborCodec.decodeValue(bytes, cbor2) match
              case Left(_)        => passed += 1
              case Right(decoded) => failures += s"$name [should have rejected]: decoded as $decoded"
          case other       =>
            failures += s"$name [unknown vector kind]: $other"

    val failed = failures.result()
    if failed.nonEmpty
    then throw new AssertionError(s"Vector failures in $resourcePath (cbor2=$cbor2):\n" + failed.mkString("\n"))
    (passed, exact, canonicalTotal)
  end runVectors

  private def hexToBytes(hex: String): Array[Byte] =
    val clean = hex.trim
    val out   = new Array[Byte](clean.length / 2)
    var i     = 0
    while i < out.length do
      out(i) = Integer.parseInt(clean.substring(i * 2, i * 2 + 2), 16).toByte
      i += 1
    out

  private def bytesToHex(bytes: Array[Byte]): String =
    val sb = new StringBuilder(bytes.length * 2)
    var i  = 0
    while i < bytes.length do
      val v = bytes(i) & 0xff
      sb.append(Character.forDigit(v >>> 4, 16)): Unit
      sb.append(Character.forDigit(v & 0xf, 16)): Unit
      i += 1
    sb.toString

  private def parseFloat(x: Any): Double =
    x.asMatchable match
      case s: String =>
        s match
          case "NaN"       => Double.NaN
          case "Infinity"  => Double.PositiveInfinity
          case "-Infinity" => Double.NegativeInfinity
          case "-0"        => -0.0
          case other       => other.toDouble
      case n: Number => n.doubleValue()

  private def parseLongAny(x: Any): Long =
    x.asMatchable match
      case n: Number => n.longValue()
      case s: String => s.toLong

  private def parseBigIntAny(x: Any): BigInt =
    x.asMatchable match
      case n: Number => BigInt(n.longValue())
      case s: String => BigInt(new BigInteger(s))

  private def parseDate(s: String): SurrealDate =
    s match
      case "-infinity" => SurrealDate.NegInfinity
      case "infinity"  => SurrealDate.Infinity
      case iso         => SurrealDate.Value(LocalDate.parse(iso))

  private def parseTime(s: String): SurrealTime =
    if s == "24:00:00"
    then SurrealTime.EndOfDay
    else SurrealTime.fromLocalTime(LocalTime.parse(s))

  private def parseInstant(s: String): (Long, Int) =
    s match
      case "-infinity" => (CborValidation.MinChronoSec, 0)
      case "infinity"  => (CborValidation.MaxChronoSec, 999999999)
      case iso         =>
        val inst = Instant.parse(iso)
        (inst.getEpochSecond, inst.getNano)

  private def parseTimestamp(s: String): SurrealTimestamp =
    s match
      case "-infinity" => SurrealTimestamp.NegInfinity
      case "infinity"  => SurrealTimestamp.Infinity
      case iso         =>
        val ldt = LocalDateTime.parse(iso)
        SurrealTimestamp.Value(ldt.toEpochSecond(ZoneOffset.UTC), ldt.getNano)

  private def parseTyped(raw: Any): SurrealValue =
    raw.asMatchable match
      case null                => SurrealValue.NullVal
      case b: Boolean          => SurrealValue.Bool(b)
      case n: Integer          => SurrealValue.Int64(n.longValue())
      case n: java.lang.Long   => SurrealValue.Int64(n.longValue())
      case n: BigInteger       => SurrealValue.Int64(n.longValueExact())
      case n: java.lang.Double => SurrealValue.Float64(n.doubleValue())
      case s: String           => SurrealValue.Str(s)
      case l: JList[?]         => SurrealValue.Arr(l.asScala.toVector.map(parseTyped))
      case m: JMap[?, ?]       =>
        val entries = m.asScala.toVector.map { case (k, v) => k.toString -> v }
        if entries.size == 1 && entries.head._1.startsWith("$") then
          val (tag, v) = entries.head
          tag match
            case "$none"       => SurrealValue.NoneVal
            case "$int"        => SurrealValue.Int64(parseLongAny(v))
            case "$float"      => SurrealValue.Float64(parseFloat(v))
            case "$i8"         => SurrealValue.I8(parseLongAny(v).toByte)
            case "$u8"         => SurrealValue.U8(U8.unsafe(parseLongAny(v).toInt))
            case "$i16"        => SurrealValue.I16(parseLongAny(v).toShort)
            case "$u16"        => SurrealValue.U16(U16.unsafe(parseLongAny(v).toInt))
            case "$i32"        => SurrealValue.I32(parseLongAny(v).toInt)
            case "$u32"        => SurrealValue.U32(U32.unsafe(parseLongAny(v)))
            case "$u64"        => SurrealValue.U64(U64.unsafe(parseBigIntAny(v)))
            case "$f16"        => SurrealValue.F16(F16.unsafe(parseFloat(v).toFloat))
            case "$f32"        => SurrealValue.F32(parseFloat(v).toFloat)
            case "$decimal"    => SurrealValue.Decimal(SurrealDecimal.unsafe(v.toString))
            case "$bigdecimal" => SurrealValue.BigDecimalVal(SurrealBigDecimal.unsafe(v.toString))
            case "$string"     => SurrealValue.Str(v.toString)
            case "$bytes"      => SurrealValue.Bytes(hexToBytes(v.toString))
            case "$uuid"       => SurrealValue.Uuid(UUID.fromString(v.toString))
            case "$datetime"   =>
              val (s, ns) = parseInstant(v.toString)
              SurrealValue.Datetime(s, ns)
            case "$duration"   =>
              val l = v.asInstanceOf[JList[?]].asScala
              SurrealValue.Duration(SurrealDuration.unsafe(parseBigIntAny(l(0)), parseLongAny(l(1)).toInt))
            case "$date"       => SurrealValue.PlainDate(parseDate(v.toString))
            case "$time"       => SurrealValue.PlainTime(parseTime(v.toString))
            case "$timestamp"  => SurrealValue.Timestamp(parseTimestamp(v.toString))
            case "$interval"   =>
              val l = v.asInstanceOf[JList[?]].asScala
              SurrealValue.Interval(SurrealInterval(parseLongAny(l(0)).toInt, parseLongAny(l(1)).toInt, parseLongAny(l(2))))
            case "$array"      => SurrealValue.Arr(v.asInstanceOf[JList[?]].asScala.toVector.map(parseTyped))
            case "$object"     => SurrealValue.Obj(v.asInstanceOf[JMap[?, ?]].asScala.toVector.map { case (k, x) => k.toString -> parseTyped(x) })
            case "$set"        => SurrealValue.SetVal(v.asInstanceOf[JList[?]].asScala.toVector.map(parseTyped))
            case "$table"      => SurrealValue.Table(v.toString)
            case "$record"     =>
              val rm = v.asInstanceOf[JMap[String, Any]].asScala
              val kv = parseTyped(rm("key"))
              kv match
                case SurrealValue.Range(s, e) =>
                  val parsed =
                    for
                      sb <- RecordKey.boundFromValue(s)
                      eb <- RecordKey.boundFromValue(e)
                    yield SurrealValue.RecordRangeVal(rm("table").toString, sb, eb)
                  parsed.fold(msg => throw new IllegalArgumentException(msg), identity)
                case other                    =>
                  val key = RecordKey.fromSurrealValue(other).fold(msg => throw new IllegalArgumentException(msg), identity)
                  SurrealValue.RecordIdVal(rm("table").toString, key)
            case "$range"      =>
              val rm                                      = v.asInstanceOf[JMap[String, Any]].asScala
              def parseBound(x: Any): Bound[SurrealValue] =
                x.asMatchable match
                  case null           => Bound.Unbounded
                  case bm: JMap[?, ?] =>
                    val bs = bm.asInstanceOf[JMap[String, Any]].asScala
                    if bs.contains("included")
                    then Bound.Included(parseTyped(bs("included")))
                    else Bound.Excluded(parseTyped(bs("excluded")))
              SurrealValue.Range(parseBound(rm("start")), parseBound(rm("end")))
            case "$file"       =>
              val fm = v.asInstanceOf[JMap[String, Any]].asScala
              SurrealValue.File(FileRef(fm("bucket").toString, fm("key").toString))
            case "$geometry"   => SurrealValue.Geom(parseGeo(v.asInstanceOf[JMap[String, Any]]))
            case "$regex"      => SurrealValue.Regex(SurrealRegex(v.toString))
            case _             => SurrealValue.Obj(entries.map { case (k, x) => k -> parseTyped(x) })
        else SurrealValue.Obj(entries.map { case (k, x) => k -> parseTyped(x) })
  end parseTyped

  private def parseGeo(m: JMap[String, Any]): Geometry =
    val s                              = m.asScala
    def pt(x: Any): Geometry.Point     =
      val l = x.asInstanceOf[JList[?]].asScala
      Geometry.Point(parseFloat(l(0)), parseFloat(l(1)))
    def line(x: Any): Geometry.Line    =
      Geometry.Line(x.asInstanceOf[JList[?]].asScala.toVector.map(pt))
    def poly(x: Any): Geometry.Polygon =
      val rings = x.asInstanceOf[JList[?]].asScala.toVector.map(line)
      Geometry.Polygon(rings.head, rings.tail)
    s("type").toString match
      case "Point"              => pt(s("coordinates"))
      case "LineString"         => line(s("coordinates"))
      case "Polygon"            => poly(s("coordinates"))
      case "MultiPoint"         => Geometry.MultiPoint(s("coordinates").asInstanceOf[JList[?]].asScala.toVector.map(pt))
      case "MultiLineString"    => Geometry.MultiLine(s("coordinates").asInstanceOf[JList[?]].asScala.toVector.map(line))
      case "MultiPolygon"       => Geometry.MultiPolygon(s("coordinates").asInstanceOf[JList[?]].asScala.toVector.map(poly))
      case "GeometryCollection" => Geometry.Collection(s("geometries").asInstanceOf[JList[?]].asScala.toVector.map(x => parseGeo(x.asInstanceOf[JMap[String, Any]])))

  private def floatEq(a: Double, b: Double): Boolean =
    if java.lang.Double.isNaN(a) && java.lang.Double.isNaN(b)
    then true
    else java.lang.Double.doubleToRawLongBits(a) == java.lang.Double.doubleToRawLongBits(b)

  private def keyEq(a: RecordKey, b: RecordKey): Boolean =
    (a, b) match
      case (RecordKey.Arr(x), RecordKey.Arr(y)) => x.size == y.size && x.zip(y).forall(valueEq)
      case (RecordKey.Obj(x), RecordKey.Obj(y)) =>
        val xm = x.toMap
        val ym = y.toMap
        xm.keySet == ym.keySet && xm.keys.forall(k => valueEq(xm(k), ym(k)))
      case _                                    => a == b

  private def boundKeyEq(a: Bound[RecordKey], b: Bound[RecordKey]): Boolean =
    (a, b) match
      case (Bound.Included(x), Bound.Included(y)) => keyEq(x, y)
      case (Bound.Excluded(x), Bound.Excluded(y)) => keyEq(x, y)
      case (Bound.Unbounded, Bound.Unbounded)     => true
      case _                                      => false

  private def boundEq(a: Bound[SurrealValue], b: Bound[SurrealValue]): Boolean =
    (a, b) match
      case (Bound.Included(x), Bound.Included(y)) => valueEq(x, y)
      case (Bound.Excluded(x), Bound.Excluded(y)) => valueEq(x, y)
      case (Bound.Unbounded, Bound.Unbounded)     => true
      case _                                      => false

  private def valueEq(a: SurrealValue, b: SurrealValue): Boolean =
    (a, b) match
      case (SurrealValue.Float64(x), SurrealValue.Float64(y))                                 => floatEq(x, y)
      case (SurrealValue.F16(x), SurrealValue.F16(y))                                         => floatEq(x.value.toDouble, y.value.toDouble)
      case (SurrealValue.F32(x), SurrealValue.F32(y))                                         => floatEq(x.toDouble, y.toDouble)
      case (SurrealValue.Bytes(x), SurrealValue.Bytes(y))                                     => Arrays.equals(x, y)
      case (SurrealValue.Arr(x), SurrealValue.Arr(y))                                         => x.size == y.size && x.zip(y).forall(valueEq)
      case (SurrealValue.Obj(x), SurrealValue.Obj(y))                                         =>
        val xm = x.toMap
        val ym = y.toMap
        xm.keySet == ym.keySet && xm.keys.forall(k => valueEq(xm(k), ym(k)))
      case (SurrealValue.SetVal(x), SurrealValue.SetVal(y))                                   =>
        x.size == y.size && x.forall(e => y.exists(valueEq(e, _)))
      case (SurrealValue.RecordIdVal(t1, k1), SurrealValue.RecordIdVal(t2, k2))               =>
        t1 == t2 && keyEq(k1, k2)
      case (SurrealValue.RecordRangeVal(t1, s1, e1), SurrealValue.RecordRangeVal(t2, s2, e2)) =>
        t1 == t2 && boundKeyEq(s1, s2) && boundKeyEq(e1, e2)
      case (SurrealValue.Range(s1, e1), SurrealValue.Range(s2, e2))                           =>
        boundEq(s1, s2) && boundEq(e1, e2)
      case _                                                                                  => a == b
