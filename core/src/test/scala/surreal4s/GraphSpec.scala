package surreal4s

import scala.compiletime.testing.{typeCheckErrors, typeChecks}

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import surreal4s.codec.{FieldNaming, SurrealCodec}

final class GraphSpec extends AnyWordSpec, Matchers:
  import GraphSpec.*

  "Typed graph DSL" should {
    "compile record-rooted multi-hop traversal with inline predicate and backtick-escaped identifiers" in {
      val path = riders.id("jett") -> rode.where(_.season === 2026) -> machines -> madeBy -> brands
      val sql  = path.renderSql

      sql.text shouldBe "SELECT * FROM $p0->(`rode` WHERE `season` = $p1)->`machine`->`made_by`->`brand`"
      sql.vars.map((k, v) => k -> v.toSurrealValue) shouldBe Vector(
        "p0" -> SurrealValue.RecordIdVal("rider", RecordKey.Str("jett")),
        "p1" -> SurrealValue.Int64(2026L),
      )
      sql.unsafe shouldBe false
    }

    "compile reverse and mixed-direction traversals using the single -> operator and .reverse" in {
      val path = brands.id("honda") -> madeBy.reverse -> machines -> rode.reverse -> riders
      val sql  = path.renderSql

      sql.text shouldBe "SELECT * FROM $p0<-`made_by`<-`machine`<-`rode`<-`rider`"
      sql.vars.map((k, v) => k -> v.toSurrealValue) shouldBe Vector("p0" -> SurrealValue.RecordIdVal("brand", RecordKey.Str("honda")))
    }

    "preserve predicates when calling .reverse or .both after .where on an EdgeStep" in {
      val revFiltered = (machines.id("crf450") -> rode.where(_.season === 2026).reverse -> riders).renderSql
      revFiltered.text shouldBe "SELECT * FROM $p0<-(`rode` WHERE `season` = $p1)<-`rider`"
      revFiltered.vars.map((k, v) => k -> v.toSurrealValue) shouldBe Vector(
        "p0" -> SurrealValue.RecordIdVal("machine", RecordKey.Str("crf450")),
        "p1" -> SurrealValue.Int64(2026L),
      )

      val bothFiltered = (riders.id("jett") -> knows.where(_.verified).both -> riders).renderSql
      bothFiltered.text shouldBe "SELECT * FROM $p0<->(`knows` WHERE `verified` = $p1)<->`rider`"
      bothFiltered.vars.map((k, v) => k -> v.toSurrealValue) shouldBe Vector(
        "p0" -> SurrealValue.RecordIdVal("rider", RecordKey.Str("jett")),
        "p1" -> SurrealValue.Bool(true),
      )
    }

    "compile multi-id root traversals with Table.ids and path orderBy/limit/start" in {
      val path = (riders.ids(riders.id("jett"), riders.id("hunter")) -> rode -> machines).distinct
        .orderBy(machines.field(_.cc).desc)
        .limit(5)
        .start(1)
      val sql  = path.renderSql

      sql.text shouldBe "SELECT * FROM array::distinct(array::flatten(SELECT VALUE ->`rode`->`machine` FROM $p0)) ORDER BY `cc` DESC LIMIT $p1 START $p2"
      sql.vars.map((k, v) => k -> v.toSurrealValue) shouldBe Vector(
        "p0" -> SurrealValue.Arr(
          Vector(
            SurrealValue.RecordIdVal("rider", RecordKey.Str("jett")),
            SurrealValue.RecordIdVal("rider", RecordKey.Str("hunter")),
          )
        ),
        "p1" -> SurrealValue.Int64(5L),
        "p2" -> SurrealValue.Int64(1L),
      )
    }

    "compile bidirectional traversals with .both on symmetric edges" in {
      val path = riders.id("jett") -> knows.both -> riders
      val sql  = path.renderSql

      sql.text shouldBe "SELECT * FROM $p0<->`knows`<->`rider`"
    }

    "preserve duplicates by default and apply array::distinct only when .distinct is called" in {
      val dupRecord    = (riders.id("jett") -> rode -> machines).renderSql
      val uniqueRecord = (riders.id("jett") -> rode -> machines).distinct.renderSql

      dupRecord.text shouldBe "SELECT * FROM $p0->`rode`->`machine`"
      uniqueRecord.text shouldBe "SELECT * FROM array::distinct($p0->`rode`->`machine`)"

      val dupTable    = (riders.where(_.country === "AU") -> rode -> machines).renderSql
      val uniqueTable = (riders.where(_.country === "AU") -> rode -> machines).distinct.renderSql

      dupTable.text shouldBe "SELECT * FROM array::flatten(SELECT VALUE ->`rode`->`machine` FROM $p0 WHERE `country` = $p1)"
      dupTable.vars.map((k, v) => k -> v.toSurrealValue) shouldBe Vector(
        "p0" -> SurrealValue.Table("rider"),
        "p1" -> SurrealValue.Str("AU"),
      )
      uniqueTable.text shouldBe "SELECT * FROM array::distinct(array::flatten(SELECT VALUE ->`rode`->`machine` FROM $p0 WHERE `country` = $p1))"
    }

    "support bare boolean predicates, negated booleans, string comparisons, and equalTo/notEqualTo" in {
      val p1 = Predicate.of[Knows](_.verified)
      p1 shouldBe Predicate.Eq(FieldRef.derived("verified"), SurrealValue.Bool(true))

      val p2 = Predicate.of[Knows](!_.verified)
      p2 shouldBe Predicate.Not(Predicate.Eq(FieldRef.derived("verified"), SurrealValue.Bool(true)))

      val p3 = Predicate.of[Rider](r => r.name < "m" && r.country.equalTo("AU") && r.homeCountry.notEqualTo("XX"))
      p3.render(FieldNaming.default, _ => "$p") shouldBe "((`name` < $p AND `country` = $p) AND `homeCountry` != $p)"
    }

    "compile edge-record paths when stopping at an edge" in {
      val stints = (riders.id("jett") -> rode.where(_.season >= 2025)).renderSql
      stints.text shouldBe "SELECT * FROM $p0->(`rode` WHERE `season` >= $p1)"
    }

    "escape injection payloads inside graph edge and table identifiers and reject control chars" in {
      val evilEdge = Edge.label[Rider, Machine]("victim`; REMOVE TABLE rider; --")
      val path     = riders.id("jett") -> evilEdge -> machines
      val sql      = path.renderSql
      sql.text shouldBe "SELECT * FROM $p0->`victim\\`; REMOVE TABLE rider; --`->`machine`"

      an[IllegalArgumentException] should be thrownBy Table[Rider]("bad\u0000name")
      an[IllegalArgumentException] should be thrownBy Table[Rider]("")
    }

    "reject models declaring reserved id, in, or out fields on Table and Edge" in {
      an[IllegalArgumentException] should be thrownBy Table[ModelWithId]("bad_table")
      an[IllegalArgumentException] should be thrownBy Edge[Rider, EdgeWithIn, Machine]("bad_edge_in")
      an[IllegalArgumentException] should be thrownBy Edge[Rider, EdgeWithOut, Machine]("bad_edge_out")
      an[IllegalArgumentException] should be thrownBy Edge[Rider, ModelWithId, Machine]("bad_edge_id")
    }

    "carry table FieldNaming on Table.id without affecting RecordId equality" in {
      val snaked = Table[Rider]("rider", FieldNaming.snakeCase)
      val id1    = snaked.id("jett")
      val id2    = RecordId[Rider]("rider", "jett")
      id1 shouldBe id2
      id1.hashCode shouldBe id2.hashCode
      id1.tableNaming shouldBe Some(FieldNaming.snakeCase)
    }

    "apply FieldNaming when rendering predicates" in {
      val namedRiders = riders.withNaming(FieldNaming.snakeCase)
      val path        = namedRiders.where(_.homeCountry === "AU") -> rode -> machines
      path.renderSql.text should include("`home_country` = $p1")
    }

    "reject every invalid hop directly without ever falling back to Predef.ArrowAssoc Tuple2" in {
      val recErrors = typeCheckErrors("""
        import surreal4s.*
        import surreal4s.GraphSpec.*
        val _ = riders.id("jett") -> madeBy
      """)
      recErrors should not be empty
      recErrors.map(_.message).mkString("\n") should include("cannot traverse from RecordId")

      val tblWrongEdge = typeCheckErrors("""
        import surreal4s.*
        import surreal4s.GraphSpec.*
        val _ = riders -> madeBy
      """)
      tblWrongEdge should not be empty

      val edgeAfterEdge = typeCheckErrors("""
        import surreal4s.*
        import surreal4s.GraphSpec.*
        val _ = riders.id("jett") -> rode -> madeBy
      """)
      edgeAfterEdge should not be empty
      edgeAfterEdge.map(_.message).mkString("\n") should include("After an edge, -> expects a Table or TableQuery")

      val tableAfterPath = typeCheckErrors("""
        import surreal4s.*
        import surreal4s.GraphSpec.*
        val _ = (riders.id("jett") -> rode -> machines) -> brands
      """)
      tableAfterPath should not be empty
      tableAfterPath.map(_.message).mkString("\n") should include("After a node, table, or path, -> expects an Edge or EdgeStep")

      val tableAfterTable = typeCheckErrors("""
        import surreal4s.*
        import surreal4s.GraphSpec.*
        val _ = riders -> machines
      """)
      tableAfterTable should not be empty
      tableAfterTable.map(_.message).mkString("\n") should include("After a node, table, or path, -> expects an Edge or EdgeStep")

      val tableAfterQuery = typeCheckErrors("""
        import surreal4s.*
        import surreal4s.GraphSpec.*
        val _ = riders.where(_.country === "AU") -> machines
      """)
      tableAfterQuery should not be empty
      tableAfterQuery.map(_.message).mkString("\n") should include("After a node, table, or path, -> expects an Edge or EdgeStep")

      typeChecks("""
        import surreal4s.*
        val pairs = Map("name" -> "alice", "country" -> "AU")
        val _ = pairs
      """) shouldBe true
    }

    "reject invalid target table directly at the offending hop" in {
      val errors = typeCheckErrors("""
        import surreal4s.*
        import surreal4s.GraphSpec.*
        val _ = riders.id("jett") -> rode -> brands
      """)
      errors should not be empty
      val msg    = errors.map(_.message).mkString("\n")
      msg should include("After an edge, -> expects a Table or TableQuery")
    }

    "reject forward traversal from the target side when .reverse is required" in {
      val errors = typeCheckErrors("""
        import surreal4s.*
        import surreal4s.GraphSpec.*
        val _ = machines.id("crf450") -> rode -> riders
      """)
      errors should not be empty
      val msg    = errors.map(_.message).mkString("\n")
      msg should include("cannot traverse from RecordId")
      msg should include("EdgeMatches")
    }

    "reject .both on asymmetric edges with a clear message" in {
      val errors = typeCheckErrors("""
        import surreal4s.*
        import surreal4s.GraphSpec.*
        val _ = rode.both
      """)
      errors should not be empty
      errors.map(_.message).mkString("\n") should include("bidirectional traversal (.both) requires an edge with identical source and target types")
    }

    "keep Edge.label identity types distinct across different label names" in {
      typeChecks("""
        import surreal4s.*
        import surreal4s.GraphSpec.*
        def acceptMadeBy(id: RecordId[Edge.Empty["made_by"]]): Unit = ()
        val wrongId: RecordId[Edge.Empty["sponsored_by"]] = RecordId("sponsored_by", "1")
        acceptMadeBy(wrongId)
      """) shouldBe false
    }

    "reject relate with swapped or wrong RecordId types" in {
      typeChecks("""
        import surreal4s.*
        import surreal4s.GraphSpec.*
        def check[F[*], S[*]](client: SurrealClient[F, S]): Unit =
          client.relate(machines.id("crf450"), rode, riders.id("jett"), Rode(2026))
      """) shouldBe false

      typeChecks("""
        import surreal4s.*
        import surreal4s.GraphSpec.*
        def check[F[*], S[*]](client: SurrealClient[F, S]): Unit =
          client.relate(riders.id("jett"), rode, brands.id("honda"), Rode(2026))
      """) shouldBe false
    }

    "not expose run, transaction, or live on SurrealTransaction" in {
      typeChecks("""
        import surreal4s.*
        def check[F[*], S[*]](tx: SurrealTransaction[F, S]): F[Long] =
          tx.run[Long]("fn::count_all")
      """) shouldBe false

      typeChecks("""
        import surreal4s.*
        def check[F[*], S[*]](tx: SurrealTransaction[F, S]): F[Unit] =
          tx.transaction()(_ => ???)
      """) shouldBe false

      typeChecks("""
        import surreal4s.*
        import surreal4s.GraphSpec.*
        def check[F[*], S[*]](tx: SurrealTransaction[F, S]): Any =
          tx.live(riders)
      """) shouldBe false
    }

    "reject non-existent fields and mismatched types in where predicates" in {
      typeChecks("""
        import surreal4s.*
        import surreal4s.GraphSpec.*
        val _ = rode.where(_.model === "CRF")
      """) shouldBe false

      typeChecks("""
        import surreal4s.*
        import surreal4s.GraphSpec.*
        val _ = riders.where(_.country === 42)
      """) shouldBe false

      typeChecks("""
        import surreal4s.*
        import surreal4s.GraphSpec.*
        val _ = Field.of[Rider](_.doesNotExist)
      """) shouldBe false
    }
  }

object GraphSpec:
  final case class Rider(name: String, country: String, homeCountry: String = "AU") derives SurrealCodec
  final case class Machine(model: String, cc: Int) derives SurrealCodec
  final case class Brand(name: String, country: String) derives SurrealCodec
  final case class Rode(season: Int) derives SurrealCodec
  final case class Knows(verified: Boolean) derives SurrealCodec

  final case class ModelWithId(id: String, name: String) derives SurrealCodec
  final case class EdgeWithIn(in: String, weight: Int) derives SurrealCodec
  final case class EdgeWithOut(out: String, weight: Int) derives SurrealCodec

  val riders   = Table[Rider]("rider")
  val machines = Table[Machine]("machine")
  val brands   = Table[Brand]("brand")

  val rode        = Edge[Rider, Rode, Machine]("rode")
  val madeBy      = Edge.label[Machine, Brand]("made_by")
  val sponsoredBy = Edge.label[Machine, Brand]("sponsored_by")
  val knows       = Edge[Rider, Knows, Rider]("knows")
