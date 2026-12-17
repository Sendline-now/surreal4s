package surreal4s.codec

final case class FieldNaming(
    transform: String => String,
    overrides: Map[String, String] = Map.empty,
):
  def encode(scalaName: String): String =
    overrides.getOrElse(scalaName, transform(scalaName))

  def withOverride(scalaName: String, wireName: String): FieldNaming =
    copy(overrides = overrides.updated(scalaName, wireName))

  def withOverrides(entries: (String, String)*): FieldNaming =
    copy(overrides = overrides ++ entries)

object FieldNaming:
  val identity: FieldNaming = FieldNaming(scala.Predef.identity)
  val default: FieldNaming  = identity

  val snakeCase: FieldNaming = FieldNaming(camelToSeparated(_, '_'))
  val kebabCase: FieldNaming = FieldNaming(camelToSeparated(_, '-'))

  def camelToSeparated(name: String, sep: Char): String =
    if name.isEmpty
    then name
    else
      val sb  = new StringBuilder(name.length + 4)
      var idx = 0
      while idx < name.length do
        val ch = name.charAt(idx)
        if ch.isUpper then
          val prevLowerOrDigit = idx > 0 && (name.charAt(idx - 1).isLower || name.charAt(idx - 1).isDigit)
          val nextLower        = idx + 1 < name.length && name.charAt(idx + 1).isLower
          val prevUpper        = idx > 0 && name.charAt(idx - 1).isUpper
          if idx > 0 && (prevLowerOrDigit || (prevUpper && nextLower))
          then sb.append(sep): Unit
          sb.append(ch.toLower): Unit
        else sb.append(ch): Unit
        idx += 1
      sb.toString
