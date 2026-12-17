package surreal4s.sql

import java.nio.charset.StandardCharsets

import scala.compiletime.asMatchable

final class Identifier private (val value: String):
  def escaped: String = Identifier.escape(value)

  override def equals(other: Any): Boolean =
    other.asMatchable match
      case that: Identifier => this.value == that.value
      case _                => false

  override def hashCode(): Int = value.hashCode()

  override def toString: String = s"Identifier($value)"

object Identifier:
  val ProtectedVarNames: Set[String] = Set("access", "auth", "token", "session")

  def of(value: String): Identifier =
    validate(value)
    new Identifier(value)

  def validate(value: String): String =
    if value.isEmpty
    then throw new IllegalArgumentException("Identifier must not be empty")
    if value.exists(ch => ch == '\u0000' || ch.isControl)
    then throw new IllegalArgumentException("Identifier must not contain control characters")
    if !StandardCharsets.UTF_8.newEncoder().canEncode(value)
    then throw new IllegalArgumentException("Identifier must be valid UTF-8")
    value

  def escape(value: String): String =
    validate(value)
    val sb = new StringBuilder(value.length + 2)
    sb.append('`'): Unit
    var i  = 0
    while i < value.length do
      val ch = value.charAt(i)
      if ch == '\\' || ch == '`' then sb.append('\\'): Unit
      sb.append(ch): Unit
      i += 1
    sb.append('`'): Unit
    sb.toString

  def validateVariableName(name: String): String =
    validate(name)
    if ProtectedVarNames.contains(name)
    then throw new IllegalArgumentException(s"Cannot bind protected SurrealDB variable name: '$name'")
    name
