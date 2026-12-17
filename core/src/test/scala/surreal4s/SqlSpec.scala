package surreal4s

import scala.compiletime.testing.typeChecks

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import surreal4s.sql.*
import surreal4s.codec.{FieldNaming, SurrealCodec}

final class SqlSpec extends AnyWordSpec, Matchers:
  import SqlSpec.*

  "sql interpolator" should {
    "bind tables as Tag 7, record IDs as Tag 8, record ranges as Tag 8+49, strings as CBOR text, fields as escaped identifiers, and flatten predicates" in {
      val country  = "AU'; DROP TABLE rider; --"
      val field    = riders.field(_.homeCountry)
      val pred     = Predicate.of[Rider](r => r.country === "AU" && r.name =!= "Nobody")
      val id       = riders.id("jett")
      val range    = riders.range(Bound.Included(RecordKey.Str("a")), Bound.Excluded(RecordKey.Str("z")))
      val query    = sql"SELECT $field FROM $riders WHERE id = $id AND id IN $range AND country = $country AND $pred"
      val rendered = query.render(FieldNaming.snakeCase)

      rendered.text shouldBe
        "SELECT `home_country` FROM $s4s_0 WHERE id = $s4s_1 AND id IN $s4s_2 AND country = $s4s_3 AND (`country` = $s4s_4 AND `name` != $s4s_5)"
      rendered.vars.map((k, v) => k -> v.toSurrealValue) shouldBe Vector(
        "s4s_0" -> SurrealValue.Table("rider"),
        "s4s_1" -> SurrealValue.RecordIdVal("rider", RecordKey.Str("jett")),
        "s4s_2" -> SurrealValue.RecordRangeVal("rider", Bound.Included(RecordKey.Str("a")), Bound.Excluded(RecordKey.Str("z"))),
        "s4s_3" -> SurrealValue.Str(country),
        "s4s_4" -> SurrealValue.Str("AU"),
        "s4s_5" -> SurrealValue.Str("Nobody"),
      )
      rendered.unsafe shouldBe false
    }

    "propagate unsafe flag when composing Sql.unsafeRaw" in {
      val safe   = sql"SELECT * FROM $riders"
      val unsafe = safe ++ Sql.unsafeRaw(" LIMIT 5")
      safe.unsafe shouldBe false
      unsafe.unsafe shouldBe true
      unsafe.render().unsafe shouldBe true
    }

    "reject parameter placeholders inside string literals or comments" in {
      val badLiteral = sql"SELECT '$riders'"
      an[IllegalArgumentException] should be thrownBy badLiteral.render()

      val badComment = sql"SELECT * FROM rider -- $riders"
      an[IllegalArgumentException] should be thrownBy badComment.render()

      val badBlockComment = sql"SELECT * /* $riders */ FROM rider"
      an[IllegalArgumentException] should be thrownBy badBlockComment.render()
    }

    "reject protected variable names in Identifier.validateVariableName" in {
      an[IllegalArgumentException] should be thrownBy Identifier.validateVariableName("auth")
      an[IllegalArgumentException] should be thrownBy Identifier.validateVariableName("token")
      an[IllegalArgumentException] should be thrownBy Identifier.validateVariableName("access")
      an[IllegalArgumentException] should be thrownBy Identifier.validateVariableName("session")
      Identifier.validateVariableName("season") shouldBe "season"
    }

    "reject non-literal StringContext and values without SurrealEncoder at compile time" in {
      typeChecks("""
        import surreal4s.sql.*
        val parts = Seq("SELECT ", "")
        StringContext(parts*).sql(1)
      """) shouldBe false

      typeChecks("""
        import surreal4s.sql.*
        final class OpaqueNoCodec
        val x = new OpaqueNoCodec
        sql"SELECT $x"
      """) shouldBe false
    }
  }

object SqlSpec:
  final case class Rider(name: String, country: String, homeCountry: String) derives SurrealCodec
  val riders = Table[Rider]("rider")
