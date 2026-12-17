package surreal4s.codec

import java.util.UUID
import java.time.{Duration as JDuration, Instant, LocalDate, LocalDateTime, LocalTime}

import scala.concurrent.duration.*
import scala.compiletime.testing.typeChecks

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import surreal4s.*

final class SurrealCodecSpec extends AnyWordSpec, Matchers:
  import SurrealCodecSpec.*

  "Derived SurrealCodec" should {
    "round-trip nested case classes with all SurrealDB 4.0 types" in {
      val sample = Telemetry(
        riderId = RecordId[Rider]("rider", "jett"),
        lapCount = U16.unsafe(24),
        gear = U8.unsafe(5),
        rpm = U32.unsafe(14200L),
        odometer = U64.unsafe(BigInt("18446744073709551615")),
        temp = F16.unsafe(92.5f),
        recordedAt = Instant.parse("2026-05-01T14:22:10.123456789Z"),
        raceDay = LocalDate.of(2026, 5, 1),
        pitTime = LocalTime.of(14, 22, 10),
        localTs = LocalDateTime.of(2026, 5, 1, 14, 22, 10),
        span = SurrealInterval(1, 2, 3500L),
        lapDuration = SurrealDuration.unsafe(BigInt(95), 420000000),
        ratio = BigDecimal("123.456"),
        huge = BigDecimal("79228162514264337593543950336.50"),
        pattern = SurrealRegex("^crf[0-9]+$"),
        tags = Set("450sx", "factory"),
        note = Some("clean lap"),
        absentNote = None,
        nullableNull = Nullable.Null,
        nullableNone = Nullable.None,
        nullableVal = Nullable.Value(42),
      )

      val encoded = CborCodec.encode(sample)
      val decoded = CborCodec.decode[Telemetry](encoded)
      decoded shouldBe Right(sample)

      val ast = CborCodec.decodeValue(encoded).toOption.get
      ast.field("absentNote") shouldBe None
      ast.field("nullableNull") shouldBe Some(SurrealValue.NullVal)
      ast.field("nullableNone") shouldBe Some(SurrealValue.NoneVal)
    }

    "respect FieldNaming snakeCase, kebabCase, and explicit overrides" in {
      val doc     = NamedDoc("Jett", 2026, "CRF450R")
      val naming  = FieldNaming.snakeCase.withOverride("bikeModel", "machine_name")
      val encoded = CborCodec.encode(doc, naming)
      val ast     = CborCodec.decodeValue(encoded).toOption.get

      ast.field("rider_name") shouldBe Some(SurrealValue.Str("Jett"))
      ast.field("race_year") shouldBe Some(SurrealValue.Int64(2026L))
      ast.field("machine_name") shouldBe Some(SurrealValue.Str("CRF450R"))

      CborCodec.decode[NamedDoc](encoded, naming) shouldBe Right(doc)
    }

    "decode Option[A] as None for absent key, Tag 6 NONE, and untagged null" in {
      val withAbsent = CborCodec.encodeValue(SurrealValue.obj("name" -> SurrealValue.Str("a")))
      val withNone   = CborCodec.encodeValue(SurrealValue.obj("name" -> SurrealValue.Str("a"), "note" -> SurrealValue.NoneVal))
      val withNull   = CborCodec.encodeValue(SurrealValue.obj("name" -> SurrealValue.Str("a"), "note" -> SurrealValue.NullVal))

      CborCodec.decode[OptionalDoc](withAbsent) shouldBe Right(OptionalDoc("a", None))
      CborCodec.decode[OptionalDoc](withNone) shouldBe Right(OptionalDoc("a", None))
      CborCodec.decode[OptionalDoc](withNull) shouldBe Right(OptionalDoc("a", None))
    }

    "fail with NumericOverflow and exact FieldPath when a wire integer exceeds target width" in {
      val payload = CborCodec.encodeValue(
        SurrealValue.obj(
          "items" -> SurrealValue.arr(
            SurrealValue.obj("small" -> SurrealValue.Int64(10L)),
            SurrealValue.obj("small" -> SurrealValue.Int64(300L)),
          )
        )
      )
      val result  = CborCodec.decode[ContainerDoc](payload)
      result shouldBe Left(DecodingError.NumericOverflow(FieldPath.Root.field("items").index(1).field("small"), "300", "Byte"))
    }

    "skip unknown CBOR tags in unused fields without failing projection decoding" in {
      val writer = new CborWriter()
      writer.writeMapHeader(3)
      writer.writeText("name")
      writer.writeText("Jett")
      writer.writeText("futureField")
      writer.writeTag(999L)
      writer.writeArrayHeader(2)
      writer.writeText("ignored")
      writer.writeInt64(123L)
      writer.writeText("country")
      writer.writeText("AU")

      CborCodec.decode[Rider](writer.toByteArray) shouldBe Right(Rider("Jett", "AU"))
    }

    "fail only the offending field with UnknownTag while preserving CBOR alignment for sibling items" in {
      val writer = new CborWriter()
      writer.writeArrayHeader(2)
      writer.writeMapHeader(2)
      writer.writeText("name")
      writer.writeTag(999L)
      writer.writeText("mystery")
      writer.writeText("country")
      writer.writeText("AU")
      writer.writeMapHeader(2)
      writer.writeText("name")
      writer.writeText("Hunter")
      writer.writeText("country")
      writer.writeText("AU")

      val reader = new CborReader(writer.toByteArray)
      reader.readArrayHeader(FieldPath.Root) shouldBe Right(2)

      val first = SurrealDecoder[Rider].decode(reader, FieldPath.Root.index(0), FieldNaming.default)
      first shouldBe Left(DecodingError.UnknownTag(FieldPath.Root.index(0).field("name"), 999L))
      reader.readMapKey(FieldPath.Root) shouldBe Right("country")
      reader.readString(FieldPath.Root) shouldBe Right("AU")

      val second = SurrealDecoder[Rider].decode(reader, FieldPath.Root.index(1), FieldNaming.default)
      second shouldBe Right(Rider("Hunter", "AU"))
    }

    "reject pathological bigdecimal inputs during pre-scan before BigDecimal construction" in {
      val hugeExp = new CborWriter()
      hugeExp.writeTag(192L)
      hugeExp.writeText("1e999999999")
      CborCodec.decodeValue(hugeExp.toByteArray).left.toOption.get shouldBe a[DecodingError.ValidationFailed]

      val tooManyDigits = new CborWriter()
      tooManyDigits.writeTag(192L)
      tooManyDigits.writeText("9" * 147456)
      CborCodec.decodeValue(tooManyDigits.toByteArray).left.toOption.get shouldBe a[DecodingError.ValidationFailed]
    }

    "reject 24:00:00 as LocalTime with guidance to use SurrealTime while decoding it losslessly as SurrealTime" in {
      val bytes = CborCodec.encode(SurrealTime.EndOfDay)
      CborCodec.decode[SurrealTime](bytes) shouldBe Right(SurrealTime.EndOfDay)
      val err   = CborCodec.decode[LocalTime](bytes).left.toOption.get
      err shouldBe a[DecodingError.ValidationFailed]
      err.message should include("SurrealTime")
    }

    "reject infinite date and timestamp as LocalDate/LocalDateTime while round-tripping SurrealDate/SurrealTimestamp" in {
      val dateBytes = CborCodec.encode(SurrealDate.Infinity)
      CborCodec.decode[SurrealDate](dateBytes) shouldBe Right(SurrealDate.Infinity)
      CborCodec.decode[LocalDate](dateBytes).left.toOption.get shouldBe a[DecodingError.ValidationFailed]

      val tsBytes = CborCodec.encode(SurrealTimestamp.NegInfinity)
      CborCodec.decode[SurrealTimestamp](tsBytes) shouldBe Right(SurrealTimestamp.NegInfinity)
      CborCodec.decode[LocalDateTime](tsBytes).left.toOption.get shouldBe a[DecodingError.ValidationFailed]
    }

    "never coerce a plain string into RecordId" in {
      val bytes = CborCodec.encode("rider:jett")
      CborCodec.decode[RecordId[Rider]](bytes) shouldBe Left(DecodingError.TypeMismatch(FieldPath.Root, "record", "string"))
    }

    "decode Record[A] and EdgeRecord[From, Data, To] with table verification" in {
      val riderMap   = CborCodec.encodeValue(
        SurrealValue.obj(
          "country" -> SurrealValue.Str("AU"),
          "id"      -> SurrealValue.RecordIdVal("rider", RecordKey.Str("jett")),
          "name"    -> SurrealValue.Str("Jett Lawrence"),
        )
      )
      val checkedDec = SurrealDecoder.recordDecoder[Rider](Some("rider"))
      CborCodec.decode[Record[Rider]](riderMap)(using checkedDec) shouldBe Right(
        Record(RecordId[Rider]("rider", "jett"), Rider("Jett Lawrence", "AU"))
      )

      val wrongTableDec = SurrealDecoder.recordDecoder[Rider](Some("machine"))
      CborCodec.decode[Record[Rider]](riderMap)(using wrongTableDec) shouldBe Left(
        DecodingError.TableMismatch(FieldPath.Root.field("id"), "machine", "rider")
      )

      val edgeMap = CborCodec.encodeValue(
        SurrealValue.obj(
          "id"     -> SurrealValue.RecordIdVal("rode", RecordKey.Uuid(UUID.fromString("0189e0a5-1c3d-7abc-8def-0123456789ab"))),
          "in"     -> SurrealValue.RecordIdVal("rider", RecordKey.Str("jett")),
          "out"    -> SurrealValue.RecordIdVal("machine", RecordKey.Str("crf450")),
          "season" -> SurrealValue.Int64(2026L),
        )
      )
      val edgeDec = SurrealDecoder.edgeRecordDecoder[Rider, Rode, Machine](Some("rode"), Some("rider"), Some("machine"))
      val decoded = CborCodec.decode[EdgeRecord[Rider, Rode, Machine]](edgeMap)(using edgeDec)
      decoded.map(_.value) shouldBe Right(Rode(2026))
      decoded.map(_.in) shouldBe Right(RecordId[Rider]("rider", "jett"))
      decoded.map(_.out) shouldBe Right(RecordId[Machine]("machine", "crf450"))
    }

    "extract top-level id from a truncated oversized CBOR response prefix" in {
      val writer = new CborWriter()
      writer.writeMapHeader(2)
      writer.writeText("id")
      writer.writeInt64(42L)
      writer.writeText("result")
      writer.writeText("x" * 10000)

      val full   = writer.toByteArray
      val prefix = java.util.Arrays.copyOf(full, 64)
      CborReader.extractTopLevelId(prefix, prefix.length) shouldBe Some(SurrealValue.Int64(42L))
    }

    "require explicit derivation and never silently auto-derive codecs" in {
      typeChecks("""
        import surreal4s.codec.SurrealCodec
        final case class Undecorated(x: Int)
        summon[SurrealCodec[Undecorated]]
      """) shouldBe false
    }

    "round-trip BigInt values beyond u64 and below i64" in {
      val samples = Vector(
        BigInt(0),
        BigInt(Long.MaxValue),
        BigInt(Long.MinValue),
        BigInt("18446744073709551615"),
        BigInt("18446744073709551616"),
        BigInt("-18446744073709551617"),
        BigInt("1234567890123456789012345678901234567890"),
        BigInt("-9876543210987654321098765432109876543210"),
      )
      samples.foreach { bi =>
        val bytes = CborCodec.encode(bi)
        CborCodec.decode[BigInt](bytes) shouldBe Right(bi)
      }
    }

    "reject lossy Float narrowing from f64 while allowing exact values" in {
      val f64Lossy = CborCodec.encode(0.1d)
      CborCodec.decode[Float](f64Lossy).left.toOption.get shouldBe a[DecodingError.NumericOverflow]

      val f64Exact = CborCodec.encode(0.5d)
      CborCodec.decode[Float](f64Exact) shouldBe Right(0.5f)

      val f32Val = CborCodec.encode(0.1f)
      CborCodec.decode[Float](f32Val) shouldBe Right(0.1f)
    }

    "widen exact integers and decimals to Double and reject precision loss" in {
      CborCodec.decode[Double](CborCodec.encode(450L)) shouldBe Right(450.0d)
      CborCodec.decode[Double](CborCodec.encode(-42)) shouldBe Right(-42.0d)
      CborCodec.decode[Double](CborCodec.encode(BigDecimal("12.5"))) shouldBe Right(12.5d)
      CborCodec.decode[Double](CborCodec.encode(BigDecimal("0.1"))) shouldBe Right(0.1d)

      val lossyInt = (1L << 53) + 1L
      CborCodec.decode[Double](CborCodec.encode(lossyInt)).left.toOption.get shouldBe a[DecodingError.NumericOverflow]

      val lossyDec = BigDecimal("12345678901234567890.12345")
      CborCodec.decode[Double](CborCodec.encode(lossyDec)).left.toOption.get shouldBe a[DecodingError.NumericOverflow]
    }

    "return Left(MalformedCbor) for huge length headers without integer overflow" in {
      val hugeText  = Array[Byte](0x7a.toByte, 0x7f.toByte, 0xff.toByte, 0xff.toByte, 0xff.toByte)
      val hugeBytes = Array[Byte](0x5a.toByte, 0x7f.toByte, 0xff.toByte, 0xff.toByte, 0xff.toByte)

      CborCodec.decode[String](hugeText).left.toOption.get shouldBe a[DecodingError.MalformedCbor]
      CborCodec.decode[Array[Byte]](hugeBytes).left.toOption.get shouldBe a[DecodingError.MalformedCbor]
      CborCodec.decodeValue(hugeText).left.toOption.get shouldBe a[DecodingError.MalformedCbor]
      CborCodec.decodeValue(hugeBytes).left.toOption.get shouldBe a[DecodingError.MalformedCbor]
    }

    "reject overly nested SurrealValue trees in CborWriter instead of overflowing the stack" in {
      var nested: SurrealValue = SurrealValue.Int64(1L)
      var i                    = 0
      while i < CborWriter.MaxNestingDepth + 16 do
        nested = SurrealValue.Arr(Vector(nested))
        i += 1
      an[IllegalArgumentException] should be thrownBy CborCodec.encodeValue(nested)
    }

    "reject unpaired UTF-16 surrogates in CborWriter.writeText" in {
      val loneHigh = "\uD800"
      val loneLow  = "\uDC00"
      an[IllegalArgumentException] should be thrownBy CborCodec.encode(loneHigh)
      an[IllegalArgumentException] should be thrownBy CborCodec.encode(loneLow)
      val emoji    = "\uD83D\uDE80"
      CborCodec.decode[String](CborCodec.encode(emoji)) shouldBe Right(emoji)
    }

    "implement structural equality for SurrealValue.Bytes and order-independent equality for RecordKey.Obj" in {
      val b1 = SurrealValue.Bytes(Array[Byte](1, 2, 3))
      val b2 = SurrealValue.Bytes(Array[Byte](1, 2, 3))
      val b3 = SurrealValue.Bytes(Array[Byte](1, 2, 4))
      b1 shouldBe b2
      b1.hashCode shouldBe b2.hashCode
      b1 should not be b3

      val k1 = RecordKey.Obj(Vector("a" -> SurrealValue.Int64(1L), "b" -> SurrealValue.Str("x")))
      val k2 = RecordKey.Obj(Vector("b" -> SurrealValue.Str("x"), "a" -> SurrealValue.Int64(1L)))
      k1 shouldBe k2
      k1.hashCode shouldBe k2.hashCode

      val id1 = RecordId[Rider]("rider", k1)
      val id2 = RecordId[Rider]("rider", k2)
      id1 shouldBe id2
      id1.hashCode shouldBe id2.hashCode
    }

    "derive codecs for enums, sealed ADTs, recursive ADTs, and case-class defaults" in {
      CborCodec.decode[BikeClass](CborCodec.encode(BikeClass.Mx450)) shouldBe Right(BikeClass.Mx450)
      CborCodec.decodeValue(CborCodec.encode(BikeClass.Mx250)) shouldBe Right(SurrealValue.Str("Mx250"))

      val ev1: RaceEvent = RaceEvent.Lap(3, 91.2)
      val ev2: RaceEvent = RaceEvent.PitStop
      val ev3: RaceEvent = RaceEvent.Composite("combo", Vector(ev1, ev2))
      CborCodec.decode[RaceEvent](CborCodec.encode(ev1)) shouldBe Right(ev1)
      CborCodec.decode[RaceEvent](CborCodec.encode(ev2)) shouldBe Right(ev2)
      CborCodec.decode[RaceEvent](CborCodec.encode(ev3)) shouldBe Right(ev3)

      val minimal = CborCodec.encodeValue(SurrealValue.obj("name" -> SurrealValue.Str("Chase")))
      CborCodec.decode[WithDefaults](minimal) shouldBe Right(WithDefaults("Chase", Vector.empty, 1))
    }

    "round-trip FiniteDuration and java.time.Duration" in {
      val fd = 1250.milliseconds
      CborCodec.decode[FiniteDuration](CborCodec.encode(fd)) shouldBe Right(fd)

      val jd = JDuration.ofSeconds(90, 500_000_000L)
      CborCodec.decode[JDuration](CborCodec.encode(jd)) shouldBe Right(jd)

      an[IllegalArgumentException] should be thrownBy CborCodec.encode((-1).seconds)
      an[IllegalArgumentException] should be thrownBy CborCodec.encode(JDuration.ofSeconds(-1))
    }
  }

object SurrealCodecSpec:
  enum BikeClass derives SurrealCodec:
    case Mx250
    case Mx450

  sealed trait RaceEvent derives SurrealCodec
  object RaceEvent:
    case object PitStop                                                  extends RaceEvent
    final case class Lap(number: Int, seconds: Double)                   extends RaceEvent
    final case class Composite(label: String, events: Vector[RaceEvent]) extends RaceEvent

  final case class WithDefaults(name: String, tags: Vector[String] = Vector.empty, tier: Int = 1) derives SurrealCodec
  final case class Rider(name: String, country: String) derives SurrealCodec
  final case class Machine(model: String, cc: Int) derives SurrealCodec
  final case class Rode(season: Int) derives SurrealCodec

  final case class NamedDoc(riderName: String, raceYear: Int, bikeModel: String) derives SurrealCodec
  final case class OptionalDoc(name: String, note: Option[String]) derives SurrealCodec
  final case class SmallItem(small: Byte) derives SurrealCodec
  final case class ContainerDoc(items: Vector[SmallItem]) derives SurrealCodec

  final case class Telemetry(
      riderId: RecordId[Rider],
      lapCount: U16,
      gear: U8,
      rpm: U32,
      odometer: U64,
      temp: F16,
      recordedAt: Instant,
      raceDay: LocalDate,
      pitTime: LocalTime,
      localTs: LocalDateTime,
      span: SurrealInterval,
      lapDuration: SurrealDuration,
      ratio: BigDecimal,
      huge: BigDecimal,
      pattern: SurrealRegex,
      tags: Set[String],
      note: Option[String],
      absentNote: Option[String],
      nullableNull: Nullable[Int],
      nullableNone: Nullable[Int],
      nullableVal: Nullable[Int],
  ) derives SurrealCodec
