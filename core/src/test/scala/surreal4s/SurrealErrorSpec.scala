package surreal4s

import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.Base64

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import surreal4s.internal.JwtExpiry

final class SurrealErrorSpec extends AnyWordSpec, Matchers:

  "SurrealError" should {
    "classify structured SurrealDB 4.0 error kinds and nested detail kinds without matching message text" in {
      val conflict = SurrealError.parseServerError(
        SurrealValue.obj(
          "code"    -> SurrealValue.Int64(-32009L),
          "kind"    -> SurrealValue.Str("Query"),
          "message" -> SurrealValue.Str("arbitrary wording"),
          "details" -> SurrealValue.obj("kind" -> SurrealValue.Str("TransactionConflict")),
        )
      )
      conflict shouldBe a[SurrealError.TransactionConflict]

      val tokenExpired = SurrealError.parseServerError(
        SurrealValue.obj(
          "code"    -> SurrealValue.Int64(-32002L),
          "kind"    -> SurrealValue.Str("NotAllowed"),
          "message" -> SurrealValue.Str("expired"),
          "details" -> SurrealValue.obj(
            "kind"    -> SurrealValue.Str("Auth"),
            "details" -> SurrealValue.obj("kind" -> SurrealValue.Str("TokenExpired")),
          ),
        )
      )
      tokenExpired shouldBe a[SurrealError.TokenExpired]

      val sessionExpired = SurrealError.parseServerError(
        SurrealValue.obj(
          "code"    -> SurrealValue.Int64(-32000L),
          "kind"    -> SurrealValue.Str("NotAllowed"),
          "message" -> SurrealValue.Str("session expired"),
          "details" -> SurrealValue.obj(
            "kind"    -> SurrealValue.Str("Auth"),
            "details" -> SurrealValue.obj("kind" -> SurrealValue.Str("SessionExpired")),
          ),
        )
      )
      sessionExpired shouldBe a[SurrealError.SessionExpired]

      val futureUnknown = SurrealError.parseServerError(
        SurrealValue.obj(
          "kind"    -> SurrealValue.Str("FutureCustomKind"),
          "message" -> SurrealValue.Str("something new"),
        )
      )
      futureUnknown shouldBe a[SurrealError.ServerInternal]
      futureUnknown.kind shouldBe "FutureCustomKind"
    }

    "enforce a hard depth limit of 16 when walking server cause chains" in {
      var node: SurrealValue = SurrealValue.obj("kind" -> SurrealValue.Str("Internal"), "message" -> SurrealValue.Str("leaf"))
      var i                  = 0
      while i < 40 do
        node = SurrealValue.obj("kind" -> SurrealValue.Str("Internal"), "message" -> SurrealValue.Str(s"level-$i"), "cause" -> node)
        i += 1
      val parsed             = SurrealError.parseServerError(node)
      var depth              = 0
      var cur                = parsed.details.serverCause
      while cur.isDefined do
        depth += 1
        cur = cur.get.serverCause
      depth shouldBe SurrealError.MaxCauseDepth
    }

    "skip secondary NotExecuted and Cancelled entries when finding multi-statement root cause" in {
      val notExec  = SurrealError.QueryNotExecuted(ServerErrorDetails("Query", Some("NotExecuted"), None, Some(-32003L), "not executed", None))
      val conflict =
        SurrealError.TransactionConflict(ServerErrorDetails("Query", Some("TransactionConflict"), None, Some(-32009L), "conflict", None))
      val root     = SurrealError.findRootCause(Vector(0 -> notExec, 1 -> conflict))
      root shouldBe a[SurrealError.StatementFailed]
      root.asInstanceOf[SurrealError.StatementFailed].rootCause shouldBe conflict
    }

    "never expose passwords or bearer tokens in Auth, Tokens, or ClientSettings toString" in {
      val settings = ClientSettings
        .of("ws://localhost:8000/ns/app/db/main/rpc")
        .withRootAuth("admin", "super-secret-password")
      settings.toString should not include "super-secret-password"
      Auth.Token("eyJhbGciOiJIUzI1NiJ9.secret").toString should not include "eyJ"
      Tokens("access-secret", Some("refresh-secret")).toString should not include "secret"
    }
  }

  "ClientSettings and ServerVersion" should {
    "parse 4.0 scoped URLs and reject non-4.x server versions" in {
      val scoped = ClientSettings.of("ws://localhost:8000/ns/my%20app/db/main/rpc")
      scoped.isUrlScoped shouldBe true
      scoped.effectiveNamespace shouldBe Some("my app")
      scoped.effectiveDatabase shouldBe Some("main")

      val unscoped = ClientSettings.of("ws://localhost:8000/rpc").withNamespace("a").withDatabase("b")
      unscoped.isUrlScoped shouldBe false
      unscoped.effectiveNamespace shouldBe Some("a")
      unscoped.effectiveDatabase shouldBe Some("b")

      ServerVersion.parse("surrealdb-4.0.2") shouldBe Right(ServerVersion("surrealdb-4.0.2", 4, 0, 2))
      ServerVersion.parse("4.1.0-alpha.1") shouldBe Right(ServerVersion("4.1.0-alpha.1", 4, 1, 0))
      ServerVersion.parse("surrealdb-3.0.0").left.toOption.get shouldBe a[SurrealError.UnsupportedServerVersion]
      ServerVersion.parse("surrealdb-5.0.0").left.toOption.get shouldBe a[SurrealError.UnsupportedServerVersion]
    }
  }

  "JwtExpiry" should {
    "extract exp claim from valid JWTs and return None for malformed tokens" in {
      val header  = Base64.getUrlEncoder.withoutPadding().encodeToString("""{"alg":"HS256"}""".getBytes(StandardCharsets.UTF_8))
      val payload = Base64.getUrlEncoder.withoutPadding().encodeToString("""{"sub":"root","exp":1893456000}""".getBytes(StandardCharsets.UTF_8))
      JwtExpiry.extractExpiry(s"$header.$payload.sig") shouldBe Some(Instant.ofEpochSecond(1893456000L))
      JwtExpiry.extractExpiry("not-a-jwt") shouldBe None
    }
  }
