package surreal4s

import scala.annotation.{targetName, unused}

import surreal4s.sql.Identifier
import surreal4s.codec.{CborCodec, FieldNaming, SurrealEncoder}

enum FieldSegment:
  case Derived(name: String)
  case Stored(name: String)

  def render(naming: FieldNaming): String =
    this match
      case Derived(name) => Identifier.escape(naming.encode(name))
      case Stored(name)  => Identifier.escape(name)

final case class FieldRef(segments: Vector[FieldSegment]):
  def render(naming: FieldNaming): String =
    segments.map(_.render(naming)).mkString(".")

  def ++(other: FieldRef): FieldRef =
    FieldRef(segments ++ other.segments)

object FieldRef:
  def derived(name: String): FieldRef = FieldRef(Vector(FieldSegment.Derived(name)))
  def stored(name: String): FieldRef  = FieldRef(Vector(FieldSegment.Stored(name)))

opaque type Field[E, A] = FieldRef

object Field:
  def apply[E, A](ref: FieldRef): Field[E, A] = ref

  def stored[E, A](name: String, rest: String*): Field[E, A] =
    FieldRef((name +: rest).toVector.map(FieldSegment.Stored(_)))

  inline def of[E, A](inline selector: E => A): Field[E, A] =
    ${ FieldMacro.impl[E, A]('selector) }

  def of[E]: Of[E] = Of.any.asInstanceOf[Of[E]]

  final class Of[E] private[Field] ():
    inline def apply[A](inline selector: E => A): Field[E, A] =
      ${ FieldMacro.impl[E, A]('selector) }

  object Of:
    private[Field] val any: Of[Any] = new Of[Any]

  private def toValue[A](value: A)(using enc: SurrealEncoder[A]): SurrealValue =
    CborCodec.decodeValue(CborCodec.encode(value)).fold(err => throw new IllegalArgumentException(err.message), identity)

  extension [E, A](field: Field[E, A])
    def ref: FieldRef                       = field
    def render(naming: FieldNaming): String = field.render(naming)
    def asc: Sort[E]                        = Sort(field, SortDirection.Asc)
    def desc: Sort[E]                       = Sort(field, SortDirection.Desc)
    def isNone: Predicate[E]                = Predicate.IsNone(field)
    def isNull: Predicate[E]                = Predicate.IsNull(field)
    def unset: Update[E]                    = Update(Vector(UpdateOp.Unset(field)))

  extension [E, A](field: Field[E, A])(using SurrealEncoder[A])
    def equalTo(value: A): Predicate[E]    = Predicate.Eq(field, toValue(value))
    def notEqualTo(value: A): Predicate[E] = Predicate.Ne(field, toValue(value))
    def lt(value: A): Predicate[E]         = Predicate.Lt(field, toValue(value))
    def lte(value: A): Predicate[E]        = Predicate.Lte(field, toValue(value))
    def gt(value: A): Predicate[E]         = Predicate.Gt(field, toValue(value))
    def gte(value: A): Predicate[E]        = Predicate.Gte(field, toValue(value))

    @targetName("fieldEq")
    infix def ===(value: A): Predicate[E] = equalTo(value)

    @targetName("fieldNe")
    infix def =!=(value: A): Predicate[E] = notEqualTo(value)

    @targetName("fieldLt")
    infix def <(value: A): Predicate[E] = lt(value)

    @targetName("fieldLte")
    infix def <=(value: A): Predicate[E] = lte(value)

    @targetName("fieldGt")
    infix def >(value: A): Predicate[E] = gt(value)

    @targetName("fieldGte")
    infix def >=(value: A): Predicate[E] = gte(value)

    def in(values: Seq[A]): Predicate[E] =
      Predicate.In(field, values.toVector.map(toValue))

    def set(value: A): Update[E] =
      Update(Vector(UpdateOp.Set(field, toValue(value))))

  extension [E, A](field: Field[E, Option[A]]) def setNull: Update[E] = Update(Vector(UpdateOp.SetNull(field)))

  extension [E, A](field: Field[E, Nullable[A]])
    @targetName("nullableSetNull")
    def setNull: Update[E] = Update(Vector(UpdateOp.SetNull(field)))

  extension [E, A](field: Field[E, A])(using @unused numeric: Numeric[A], enc: SurrealEncoder[A])
    def inc(amount: A): Update[E] = Update(Vector(UpdateOp.Inc(field, toValue(amount))))

  extension [E, A](field: Field[E, Vector[A]])(using SurrealEncoder[A]) def append(value: A): Update[E] = Update(Vector(UpdateOp.Append(field, toValue(value))))

  extension [E, A](field: Field[E, List[A]])(using SurrealEncoder[A])
    @targetName("appendList")
    def append(value: A): Update[E] = Update(Vector(UpdateOp.Append(field, toValue(value))))

  extension [E, A](field: Field[E, Set[A]])(using SurrealEncoder[A])
    @targetName("appendSet")
    def append(value: A): Update[E] = Update(Vector(UpdateOp.Append(field, toValue(value))))
