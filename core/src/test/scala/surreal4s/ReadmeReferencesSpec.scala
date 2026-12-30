package surreal4s

import java.nio.file.{Files, Path}

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

object ReadmeReferencesSpec:

  val known: Map[String, String] = Map(
    "Auth"                  -> "core/src/main/scala/surreal4s/ClientSettings.scala",
    "Bound"                 -> "codec/src/main/scala/surreal4s/SurrealTypes.scala",
    "CborCodec"             -> "codec/src/main/scala/surreal4s/codec/CborCodec.scala",
    "ClientSettings"        -> "core/src/main/scala/surreal4s/ClientSettings.scala",
    "DecodingError"         -> "codec/src/main/scala/surreal4s/codec/DecodingError.scala",
    "Edge"                  -> "core/src/main/scala/surreal4s/Graph.scala",
    "EdgeArrow"             -> "core/src/main/scala/surreal4s/Graph.scala",
    "EdgeMatches"           -> "core/src/main/scala/surreal4s/Graph.scala",
    "Effect"                -> "core/src/main/scala/surreal4s/runtime.scala",
    "ExitCase"              -> "core/src/main/scala/surreal4s/runtime.scala",
    "F16"                   -> "codec/src/main/scala/surreal4s/SurrealTypes.scala",
    "FaultProxy"            -> "testkit/src/main/scala/surreal4s/testkit/FaultProxy.scala",
    "Field"                 -> "core/src/main/scala/surreal4s/Field.scala",
    "FieldNaming"           -> "codec/src/main/scala/surreal4s/codec/FieldNaming.scala",
    "FieldPath"             -> "codec/src/main/scala/surreal4s/codec/DecodingError.scala",
    "FieldRef"              -> "core/src/main/scala/surreal4s/Field.scala",
    "Geometry"              -> "codec/src/main/scala/surreal4s/SurrealTypes.scala",
    "GraphPath"             -> "core/src/main/scala/surreal4s/Graph.scala",
    "Identifier"            -> "core/src/main/scala/surreal4s/sql/Identifier.scala",
    "Isolation"             -> "core/src/main/scala/surreal4s/Transaction.scala",
    "LiveDiffEvent"         -> "core/src/main/scala/surreal4s/LiveEvent.scala",
    "LiveEvent"             -> "core/src/main/scala/surreal4s/LiveEvent.scala",
    "LiveRead"              -> "core/src/main/scala/surreal4s/LiveEvent.scala",
    "NodeArrow"             -> "core/src/main/scala/surreal4s/Graph.scala",
    "Nullable"              -> "codec/src/main/scala/surreal4s/SurrealTypes.scala",
    "Observer"              -> "core/src/main/scala/surreal4s/Observer.scala",
    "ObserverEvent"         -> "core/src/main/scala/surreal4s/Observer.scala",
    "Predicate"             -> "core/src/main/scala/surreal4s/Predicate.scala",
    "QueryOptions"          -> "core/src/main/scala/surreal4s/ClientSettings.scala",
    "Read"                  -> "core/src/main/scala/surreal4s/Read.scala",
    "ReadOnlyOptions"       -> "core/src/main/scala/surreal4s/Transaction.scala",
    "ReconnectPolicy"       -> "core/src/main/scala/surreal4s/ClientSettings.scala",
    "RecordId"              -> "codec/src/main/scala/surreal4s/RecordTypes.scala",
    "RecordIds"             -> "core/src/main/scala/surreal4s/Table.scala",
    "RecordKey"             -> "codec/src/main/scala/surreal4s/RecordTypes.scala",
    "RecordRange"           -> "codec/src/main/scala/surreal4s/RecordTypes.scala",
    "RecordedRequest"       -> "testkit/src/main/scala/surreal4s/testkit/ScriptedTransport.scala",
    "RecordedSession"       -> "testkit/src/main/scala/surreal4s/testkit/ScriptedTransport.scala",
    "RecordingObserver"     -> "testkit/src/main/scala/surreal4s/testkit/RecordingObserver.scala",
    "RetryPolicy"           -> "core/src/main/scala/surreal4s/ClientSettings.scala",
    "RuntimeLaws"           -> "testkit/src/main/scala/surreal4s/testkit/RuntimeLaws.scala",
    "ScriptedLiveFrame"     -> "testkit/src/main/scala/surreal4s/testkit/ScriptedTransport.scala",
    "ScriptedStreamFrame"   -> "testkit/src/main/scala/surreal4s/testkit/ScriptedTransport.scala",
    "ScriptedStreamSink"    -> "testkit/src/main/scala/surreal4s/testkit/ScriptedTransport.scala",
    "ScriptedTransport"     -> "testkit/src/main/scala/surreal4s/testkit/ScriptedTransport.scala",
    "ServerVersion"         -> "core/src/main/scala/surreal4s/ClientSettings.scala",
    "Sql"                   -> "core/src/main/scala/surreal4s/sql/Sql.scala",
    "StreamBridge"          -> "core/src/main/scala/surreal4s/runtime.scala",
    "StreamBufferOptions"   -> "core/src/main/scala/surreal4s/ClientSettings.scala",
    "Streamable"            -> "core/src/main/scala/surreal4s/runtime.scala",
    "SurrealBigDecimal"     -> "codec/src/main/scala/surreal4s/SurrealTypes.scala",
    "SurrealClient"         -> "core/src/main/scala/surreal4s/SurrealClient.scala",
    "SurrealClientResource" -> "runtime/zio/src/main/scala/surreal4s/runtime/zio/SurrealClientResource.scala",
    "SurrealCodec"          -> "codec/src/main/scala/surreal4s/codec/SurrealCodec.scala",
    "SurrealConnectionOps"  -> "core/src/main/scala/surreal4s/SurrealClient.scala",
    "SurrealDate"           -> "codec/src/main/scala/surreal4s/SurrealTypes.scala",
    "SurrealDecimal"        -> "codec/src/main/scala/surreal4s/SurrealTypes.scala",
    "SurrealDecoder"        -> "codec/src/main/scala/surreal4s/codec/SurrealCodec.scala",
    "SurrealDuration"       -> "codec/src/main/scala/surreal4s/SurrealTypes.scala",
    "SurrealEncoder"        -> "codec/src/main/scala/surreal4s/codec/SurrealCodec.scala",
    "SurrealError"          -> "core/src/main/scala/surreal4s/SurrealError.scala",
    "SurrealOps"            -> "core/src/main/scala/surreal4s/SurrealClient.scala",
    "SurrealRegex"          -> "codec/src/main/scala/surreal4s/SurrealTypes.scala",
    "SurrealSession"        -> "core/src/main/scala/surreal4s/SurrealClient.scala",
    "SurrealTime"           -> "codec/src/main/scala/surreal4s/SurrealTypes.scala",
    "SurrealTimestamp"      -> "codec/src/main/scala/surreal4s/SurrealTypes.scala",
    "SurrealTransaction"    -> "core/src/main/scala/surreal4s/Transaction.scala",
    "SurrealValue"          -> "codec/src/main/scala/surreal4s/SurrealValue.scala",
    "Table"                 -> "core/src/main/scala/surreal4s/Table.scala",
    "TableRead"             -> "core/src/main/scala/surreal4s/Read.scala",
    "Tokens"                -> "core/src/main/scala/surreal4s/ClientSettings.scala",
    "TransactionOptions"    -> "core/src/main/scala/surreal4s/Transaction.scala",
    "U16"                   -> "codec/src/main/scala/surreal4s/SurrealTypes.scala",
    "U32"                   -> "codec/src/main/scala/surreal4s/SurrealTypes.scala",
    "U64"                   -> "codec/src/main/scala/surreal4s/SurrealTypes.scala",
    "U8"                    -> "codec/src/main/scala/surreal4s/SurrealTypes.scala",
    "Update"                -> "core/src/main/scala/surreal4s/Update.scala",
  )

  /** Members that come from bridge4s, which has no source here. */
  val inherited: Map[String, Set[String]] = Map(
    "Effect"   -> classOf[bridge4s.AsyncEffect[?]].getMethods.map(_.getName).toSet,
    "ExitCase" -> Set("Succeeded", "Errored", "Canceled"),
  )

  val guideDocuments: List[Path] =
    Path.of("README.md") ::
      Option(Path.of("docs").toFile.listFiles).toList.flatten
        .map(_.toPath)
        .filter(_.toString.endsWith(".md"))
        .sortBy(_.toString)

  val allDocuments: List[Path] =
    (guideDocuments ++ List(
      Path.of("CHANGELOG.md"),
      Path.of("COMPATIBILITY.md"),
      Path.of("ROADMAP.md"),
      Path.of("BENCHMARKS.md"),
    )).filter(Files.exists(_))

final class ReadmeReferencesSpec extends AnyWordSpec, Matchers:
  import ReadmeReferencesSpec.{allDocuments, guideDocuments, inherited, known}

  private val fence      = "```scala"
  private val reference  = raw"\b([A-Z][A-Za-z0-9]*)\.([A-Za-z][A-Za-z0-9]*)".r
  private val definition =
    raw"\b(?:inline\s+)?(?:final\s+case\s+class|sealed\s+abstract\s+class|case\s+class|case\s+object|def|val|case|class|object|enum|type)\s+([A-Za-z][A-Za-z0-9]*)".r
  private val paramField = raw"(?m)^\s+([a-z][A-Za-z0-9]*)\s*:".r
  private val inlineCode = raw"`([^`\n]+)`".r
  private val mdLink     = raw"\[[^\]]+\]\(([^)#\s]*)(?:#([^)\s]+))?\)".r
  private val heading    = raw"^#{1,6}\s+(.+)$$".r

  private def codeBlocks(markdown: String): List[String] =
    markdown
      .split("\n")
      .foldLeft((List.empty[String], false, new StringBuilder())) { case ((blocks, inside, current), rawLine) =>
        val line = rawLine.stripSuffix("\r")
        if line.startsWith(fence) then (blocks, true, new StringBuilder())
        else if inside && line.startsWith("```") then (blocks :+ current.toString, false, new StringBuilder())
        else if inside then (blocks, true, current.append(line).append("\n"))
        else (blocks, inside, current)
      }
      ._1

  private def members(source: String): Set[String] =
    val file = Path.of(source)
    if !Files.exists(file)
    then Set.empty
    else
      val text   = Files.readString(file)
      val defs   = definition.findAllMatchIn(text).map(_.group(1)).toSet
      val fields = paramField.findAllMatchIn(text).map(_.group(1)).toSet
      val std    = Set("toString", "getMessage", "equals", "hashCode")
      defs ++ fields ++ std

  private def undefined(snippets: List[String]): List[String] =
    (for
      snippet  <- snippets
      m        <- reference.findAllMatchIn(snippet).toList
      source   <- known.get(m.group(1)).toList
      available = members(source) ++ inherited.getOrElse(m.group(1), Set.empty)
      if !available.contains(m.group(2))
    yield s"${m.group(1)}.${m.group(2)}").distinct

  private def undefinedIn(snippetsOf: String => List[String]): List[String] =
    for
      document <- guideDocuments
      name     <- undefined(snippetsOf(Files.readString(document)))
    yield s"$name in $document"

  private def headingSlug(text: String): String =
    val lowered = text.trim.toLowerCase.replaceAll("`", "")
    val cleaned = lowered.replaceAll("[^a-z0-9\\s-]", "")
    cleaned.replace(' ', '-')

  private def anchorsOf(path: Path): Set[String] =
    val text    = Files.readString(path)
    var inFence = false
    val slugs   = Set.newBuilder[String]
    text.split("\n").foreach { raw =>
      val line = raw.stripSuffix("\r")
      if line.startsWith("```") then inFence = !inFence
      else if !inFence then
        line match
          case heading(h) => slugs += headingSlug(h)
          case _          => ()
    }
    slugs.result()

  "the documents this check reads" should {
    "include README.md, docs/README.md, and all guides with valid source mappings" in {
      val names = guideDocuments.map(_.toString.replace('\\', '/'))
      names should contain allOf (
        "README.md",
        "docs/README.md",
        "docs/getting-started.md",
        "docs/connecting.md",
        "docs/graph.md",
        "docs/tables-and-updates.md",
        "docs/sql.md",
        "docs/transactions-and-sessions.md",
        "docs/streaming-and-live.md",
        "docs/codecs.md",
        "docs/runtimes.md",
        "docs/errors.md",
        "docs/testing.md",
      )

      known.values.filterNot(source => Files.exists(Path.of(source))) shouldBe empty
    }
  }

  "every surreal4s name in the documents' Scala blocks" should {
    "exist in the code" in {
      guideDocuments.flatMap(doc => codeBlocks(Files.readString(doc))) should not be empty
      val missing = undefinedIn(codeBlocks)
      withClue(s"named in a Scala block but not defined in the owning source: ${missing.mkString(", ")} — ") {
        missing shouldBe empty
      }
    }
  }

  "every surreal4s name in the documents' prose" should {
    "exist in the code" in {
      val prose   = (markdown: String) => inlineCode.findAllMatchIn(markdown).map(_.group(1)).toList
      guideDocuments.flatMap(doc => prose(Files.readString(doc))) should not be empty
      val missing = undefinedIn(prose)
      withClue(s"named in prose inline code but not defined in the owning source: ${missing.mkString(", ")} — ") {
        missing shouldBe empty
      }
    }
  }

  "every relative markdown link across README, root docs, and guides" should {
    "point to an existing file (and valid anchor when specified)" in {
      val broken = Vector.newBuilder[String]
      allDocuments.foreach { doc =>
        val dir     = Option(doc.getParent).getOrElse(Path.of("."))
        val text    = Files.readString(doc)
        var inFence = false
        text.split("\n").foreach { raw =>
          val line = raw.stripSuffix("\r")
          if line.startsWith("```") then inFence = !inFence
          else if !inFence then
            val outsideCode = inlineCode.replaceAllIn(line, "")
            mdLink.findAllMatchIn(outsideCode).foreach { m =>
              val target = m.group(1)
              val anchor = Option(m.group(2))
              if target.isEmpty && anchor.isDefined then
                val a     = anchor.get
                val slugs = anchorsOf(doc)
                if !slugs.contains(a) then broken += s"$doc -> #$a (missing same-file anchor; available: ${slugs.mkString(", ")})"
              else if target.nonEmpty && !target.startsWith("http://") && !target.startsWith("https://") && !target.startsWith("mailto:") then
                val resolved = dir.resolve(target).normalize()
                if !Files.exists(resolved) then broken += s"$doc -> $target (missing file)"
                else
                  anchor.foreach { a =>
                    if Files.isRegularFile(resolved) && resolved.toString.endsWith(".md") then
                      val slugs = anchorsOf(resolved)
                      if !slugs.contains(a) then broken += s"$doc -> $target#$a (missing anchor; available: ${slugs.mkString(", ")})"
                  }
            }
        }
      }
      val issues = broken.result()
      withClue(s"broken documentation links:\n${issues.mkString("\n")}\n") {
        issues shouldBe empty
      }
    }
  }
