package surreal4s.codec

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import surreal4s.*

final class ProductCodecSpec extends AnyWordSpec, Matchers:
  import ProductCodecSpec.*

  private def map(entries: (String, SurrealValue)*): Array[Byte] =
    CborCodec.encodeValue(SurrealValue.Obj(entries.toVector))

  "A derived product codec" should {
    "read the fields in any order, the way SurrealDB sorts them, and again in the declared order" in {
      val sorted   = map("lap" -> SurrealValue.Int64(3), "rider" -> SurrealValue.Str("Jett"), "time" -> SurrealValue.Float64(95.5))
      val declared = CborCodec.encode(Lap("Jett", 3, 95.5))

      CborCodec.decode[Lap](sorted) shouldBe Right(Lap("Jett", 3, 95.5))
      CborCodec.decode[Lap](declared) shouldBe Right(Lap("Jett", 3, 95.5))
      CborCodec.decode[Lap](sorted) shouldBe Right(Lap("Jett", 3, 95.5))
    }

    "skip unknown fields wherever they are, and still reject a repeated one" in {
      val extra    = map("id" -> SurrealValue.Str("lap:1"), "rider" -> SurrealValue.Str("Jett"), "lap" -> SurrealValue.Int64(3), "time" -> SurrealValue.Float64(1.0))
      val repeated = map("rider" -> SurrealValue.Str("Jett"), "id" -> SurrealValue.Str("a"), "lap" -> SurrealValue.Int64(3), "id" -> SurrealValue.Str("b"))

      CborCodec.decode[Lap](extra) shouldBe Right(Lap("Jett", 3, 1.0))
      CborCodec.decode[Lap](repeated) shouldBe Left(DecodingError.DuplicateKey(FieldPath.Root, "id"))
    }

    "reject a known field that comes twice" in {
      val twice = map("rider" -> SurrealValue.Str("Jett"), "lap" -> SurrealValue.Int64(3), "rider" -> SurrealValue.Str("Ken"), "time" -> SurrealValue.Float64(1.0))

      CborCodec.decode[Lap](twice) shouldBe Left(DecodingError.DuplicateKey(FieldPath.Root, "rider"))
    }

    "put the whole path into an error from a nested list" in {
      val broken = map(
        "name"  -> SurrealValue.Str("Round 1"),
        "laps"  -> SurrealValue.Arr(
          Vector(SurrealValue.Obj(Vector("rider" -> SurrealValue.Str("Jett"), "lap" -> SurrealValue.Int64(1), "time" -> SurrealValue.Str("slow"))))
        ),
        "notes" -> SurrealValue.Arr(Vector.empty),
      )

      CborCodec.decode[Race](broken) shouldBe Left(DecodingError.TypeMismatch(FieldPath.Root.field("laps").index(0).field("time"), "Double", "string"))
    }

    "switch between field namings on the same codec" in {
      val race = Race("Round 1", List(Lap("Jett", 3, 95.5)), List("dry"))

      for naming <- List(FieldNaming.snakeCase, FieldNaming.identity, FieldNaming.kebabCase, FieldNaming.snakeCase) do
        CborCodec.decode[Race](CborCodec.encode(race, naming), naming) shouldBe Right(race)

      val snake = CborCodec.decodeValue(CborCodec.encode(Wide.sample, FieldNaming.snakeCase)).toOption.get
      snake.field("field_one") shouldBe Some(SurrealValue.Int64(1))
    }

    "write the number of fields it leaves out, below and above 24 fields" in {
      val small = Lap("Jett", 3, 95.5)
      CborCodec.decode[Lap](CborCodec.encode(small)) shouldBe Right(small)

      val withNone = Wide.sample.copy(fieldTwo = None)
      CborCodec.decode[Wide](CborCodec.encode(withNone)) shouldBe Right(withNone)
      CborCodec.decode[Wide](CborCodec.encode(Wide.sample)) shouldBe Right(Wide.sample)
      CborCodec.decodeValue(CborCodec.encode(withNone)).toOption.get.field("fieldTwo") shouldBe None
    }

    "read a map of indefinite length" in {
      val writer = new CborWriter()
      writer.writeRawCbor(Array(0xbf.toByte))
      writer.writeText("rider")
      writer.writeText("Jett")
      writer.writeText("lap")
      writer.writeInt64(3)
      writer.writeText("time")
      writer.writeFloat64(95.5)
      writer.writeRawCbor(Array(0xff.toByte))

      CborCodec.decode[Lap](writer.toByteArray) shouldBe Right(Lap("Jett", 3, 95.5))
    }
  }

  "Scalars" should {
    "keep every double, float and half value exact" in {
      val values = List(0.0, -0.0, 1.5, 65504.0, 1.0e-7, 3.4028234663852886e38, 0.1, Double.MaxValue, Double.MinPositiveValue, Double.PositiveInfinity)

      values.foreach { value =>
        java.lang.Double.doubleToRawLongBits(CborCodec.decode[Double](CborCodec.encode(value)).toOption.get) shouldBe
          java.lang.Double.doubleToRawLongBits(value)
      }
      CborCodec.decode[Double](CborCodec.encode(Double.NaN)).toOption.get.isNaN shouldBe true
    }

    "read integers of every width and report the one that does not fit" in {
      List(0, 23, 24, 255, 256, 65535, 65536, Int.MaxValue, -1, -24, -25, Int.MinValue).foreach { value =>
        CborCodec.decode[Int](CborCodec.encode(value)) shouldBe Right(value)
        CborCodec.decode[Long](CborCodec.encode(value.toLong)) shouldBe Right(value.toLong)
      }
      CborCodec.decode[Long](CborCodec.encode(Long.MinValue)) shouldBe Right(Long.MinValue)
      CborCodec.decode[Int](CborCodec.encode(Int.MaxValue.toLong + 1)) shouldBe
        Left(DecodingError.NumericOverflow(FieldPath.Root, "2147483648", "Int"))
      CborCodec.decode[Short](CborCodec.encode(40000)) shouldBe Left(DecodingError.NumericOverflow(FieldPath.Root, "40000", "Short"))
    }

    "write text that is not ASCII after text that is" in {
      List("plain", "Jett Lawrence", "Rennstrecke Mücke", "日本", "a😀b", "").foreach { text =>
        CborCodec.decode[String](CborCodec.encode(text)) shouldBe Right(text)
      }
    }
  }

object ProductCodecSpec:
  final case class Lap(rider: String, lap: Int, time: Double) derives SurrealCodec

  final case class Race(name: String, laps: List[Lap], notes: List[String]) derives SurrealCodec

  final case class Wide(
      fieldOne: Int,
      fieldTwo: Option[String],
      f3: Int,
      f4: Int,
      f5: Int,
      f6: Int,
      f7: Int,
      f8: Int,
      f9: Int,
      f10: Int,
      f11: Int,
      f12: Int,
      f13: Int,
      f14: Int,
      f15: Int,
      f16: Int,
      f17: Int,
      f18: Int,
      f19: Int,
      f20: Int,
      f21: Int,
      f22: Int,
      f23: Int,
      f24: Int,
      f25: Int,
  ) derives SurrealCodec

  object Wide:
    val sample: Wide = Wide(1, Some("two"), 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25)
