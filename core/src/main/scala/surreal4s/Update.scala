package surreal4s

import scala.annotation.targetName

import surreal4s.codec.FieldNaming

enum UpdateOp:
  case Set(field: FieldRef, value: SurrealValue)
  case SetNull(field: FieldRef)
  case Unset(field: FieldRef)
  case Inc(field: FieldRef, amount: SurrealValue)
  case Append(field: FieldRef, value: SurrealValue)

final case class Update[A](ops: Vector[UpdateOp]):
  @targetName("combine")
  def ++(other: Update[A]): Update[A] = Update(ops ++ other.ops)

  def and(other: Update[A]): Update[A] = Update(ops ++ other.ops)

  def isEmpty: Boolean = ops.isEmpty

  private[surreal4s] def renderSetClause(naming: FieldNaming, nextParam: SurrealValue => String): String =
    ops.map {
      case UpdateOp.Set(f, v)    => s"${f.render(naming)} = ${nextParam(v)}"
      case UpdateOp.SetNull(f)   => s"${f.render(naming)} = NULL"
      case UpdateOp.Unset(f)     => s"${f.render(naming)} = NONE"
      case UpdateOp.Inc(f, v)    => s"${f.render(naming)} += ${nextParam(v)}"
      case UpdateOp.Append(f, v) => s"${f.render(naming)} += ${nextParam(v)}"
    }
      .mkString(", ")

object Update:
  def empty[A]: Update[A] = Update(Vector.empty)

  def combine[A](first: Update[A], rest: Update[A]*): Update[A] =
    Update(first.ops ++ rest.flatMap(_.ops))
