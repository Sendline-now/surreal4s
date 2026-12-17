package surreal4s

import scala.annotation.{compileTimeOnly, targetName}

import surreal4s.codec.{FieldNaming, SurrealEncoder}

enum Predicate[E]:
  case Eq(field: FieldRef, value: SurrealValue)
  case Ne(field: FieldRef, value: SurrealValue)
  case Lt(field: FieldRef, value: SurrealValue)
  case Lte(field: FieldRef, value: SurrealValue)
  case Gt(field: FieldRef, value: SurrealValue)
  case Gte(field: FieldRef, value: SurrealValue)
  case In(field: FieldRef, values: Vector[SurrealValue])
  case IsNone(field: FieldRef)
  case IsNull(field: FieldRef)
  case And(left: Predicate[E], right: Predicate[E])
  case Or(left: Predicate[E], right: Predicate[E])
  case Not(inner: Predicate[E])

  @targetName("and")
  infix def &&(other: Predicate[E]): Predicate[E] = Predicate.And(this, other)

  @targetName("or")
  infix def ||(other: Predicate[E]): Predicate[E] = Predicate.Or(this, other)

  @targetName("not")
  def unary_! : Predicate[E] = Predicate.Not(this)

  private[surreal4s] def render(naming: FieldNaming, nextParam: SurrealValue => String): String =
    val sb = new StringBuilder
    renderInto(sb, naming, v => sb.append(nextParam(v)): Unit)
    sb.result()

  private[surreal4s] def renderInto(sb: StringBuilder, naming: FieldNaming, emitParam: SurrealValue => Unit): Unit =
    this match
      case Eq(f, v)   =>
        sb.append(f.render(naming)).append(" = "): Unit
        emitParam(v)
      case Ne(f, v)   =>
        sb.append(f.render(naming)).append(" != "): Unit
        emitParam(v)
      case Lt(f, v)   =>
        sb.append(f.render(naming)).append(" < "): Unit
        emitParam(v)
      case Lte(f, v)  =>
        sb.append(f.render(naming)).append(" <= "): Unit
        emitParam(v)
      case Gt(f, v)   =>
        sb.append(f.render(naming)).append(" > "): Unit
        emitParam(v)
      case Gte(f, v)  =>
        sb.append(f.render(naming)).append(" >= "): Unit
        emitParam(v)
      case In(f, vs)  =>
        sb.append(f.render(naming)).append(" INSIDE "): Unit
        emitParam(SurrealValue.Arr(vs))
      case IsNone(f)  =>
        sb.append(f.render(naming)).append(" IS NONE"): Unit
      case IsNull(f)  =>
        sb.append(f.render(naming)).append(" IS NULL"): Unit
      case And(l, r)  =>
        sb.append('('): Unit
        l.renderInto(sb, naming, emitParam)
        sb.append(" AND "): Unit
        r.renderInto(sb, naming, emitParam)
        sb.append(')'): Unit
      case Or(l, r)   =>
        sb.append('('): Unit
        l.renderInto(sb, naming, emitParam)
        sb.append(" OR "): Unit
        r.renderInto(sb, naming, emitParam)
        sb.append(')'): Unit
      case Not(inner) =>
        sb.append("(NOT "): Unit
        inner.renderInto(sb, naming, emitParam)
        sb.append(')'): Unit

object Predicate:
  inline def of[E](inline expr: PredicateScope ?=> E => Boolean): Predicate[E] =
    ${ PredicateMacro.impl[E]('expr) }

final class PredicateScope private[surreal4s] ()

extension [V](lhs: V)(using PredicateScope)
  @compileTimeOnly("Use === inside .where(...) or on a Field[E, A]")
  @targetName("scopeEq")
  infix def ===[W](rhs: W)(using V =:= W, SurrealEncoder[V]): Boolean =
    throw new UnsupportedOperationException("Predicate macro did not rewrite ===")

  @compileTimeOnly("Use =!= inside .where(...) or on a Field[E, A]")
  @targetName("scopeNe")
  infix def =!=[W](rhs: W)(using V =:= W, SurrealEncoder[V]): Boolean =
    throw new UnsupportedOperationException("Predicate macro did not rewrite =!=")

  @compileTimeOnly("Use equalTo inside .where(...) or on a Field[E, A]")
  def equalTo[W](rhs: W)(using V =:= W, SurrealEncoder[V]): Boolean =
    throw new UnsupportedOperationException("Predicate macro did not rewrite equalTo")

  @compileTimeOnly("Use notEqualTo inside .where(...) or on a Field[E, A]")
  def notEqualTo[W](rhs: W)(using V =:= W, SurrealEncoder[V]): Boolean =
    throw new UnsupportedOperationException("Predicate macro did not rewrite notEqualTo")

  @compileTimeOnly("Use in inside .where(...) or on a Field[E, A]")
  def in(values: Seq[V])(using SurrealEncoder[V]): Boolean =
    throw new UnsupportedOperationException("Predicate macro did not rewrite in")

extension [V](lhs: Option[V])(using PredicateScope)
  @compileTimeOnly("Use isNone inside .where(...) or on a Field[E, A]")
  def isNone: Boolean =
    throw new UnsupportedOperationException("Predicate macro did not rewrite isNone")

  @compileTimeOnly("Use isNull inside .where(...) or on a Field[E, A]")
  def isNull: Boolean =
    throw new UnsupportedOperationException("Predicate macro did not rewrite isNull")

extension [V](lhs: Nullable[V])(using PredicateScope)
  @compileTimeOnly("Use isNone inside .where(...) or on a Field[E, A]")
  @targetName("nullableIsNone")
  def isNone: Boolean =
    throw new UnsupportedOperationException("Predicate macro did not rewrite isNone")

  @compileTimeOnly("Use isNull inside .where(...) or on a Field[E, A]")
  @targetName("nullableIsNull")
  def isNull: Boolean =
    throw new UnsupportedOperationException("Predicate macro did not rewrite isNull")
