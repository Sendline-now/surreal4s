package surreal4s

import scala.quoted.*
import scala.annotation.publicInBinary

@publicInBinary private[surreal4s] object FieldMacro:

  def impl[E: Type, A: Type](selector: Expr[E => A])(using Quotes): Expr[Field[E, A]] =
    import quotes.reflect.*

    def fail(message: String): Nothing = report.errorAndAbort(message)

    def verifyField(owner: TypeRepr, name: String, whole: Term): (TypeRepr, Expr[FieldSegment]) =
      val symbol = owner.typeSymbol
      symbol.caseFields.find(_.name == name) match
        case Some(member) =>
          (owner.memberType(member), '{ FieldSegment.Derived(${ Expr(name) }) })
        case None         =>
          val known =
            if symbol.caseFields.isEmpty
            then "it is not a case class"
            else s"its fields are ${symbol.caseFields.map(_.name).mkString(", ")}"
          fail(
            s"'$name' is not a field of ${symbol.name} ($known). " +
              s"Field selector only accepts case-class fields such as _.field or _.nested.field; got: ${whole.show}"
          )

    def segmentsOf(term: Term): List[String] =
      def loop(current: Term, acc: List[String], entity: Option[Symbol]): List[String] =
        current match
          case Inlined(_, _, inner)                        => loop(inner, acc, entity)
          case Typed(inner, _)                             => loop(inner, acc, entity)
          case Block(Nil, inner)                           => loop(inner, acc, entity)
          case Lambda(List(parameter), body)               => loop(body, acc, Some(parameter.symbol))
          case Select(qualifier, name)                     => loop(qualifier, name :: acc, entity)
          case root: Ident if entity.contains(root.symbol) => acc
          case root: Ident                                 =>
            fail(s"A field selector must start from its own parameter, such as _.field, got '${root.name}': ${term.show}")
          case other                                       =>
            fail(s"Expected a field selector such as _.field or _.nested.field, got: ${other.show}")

      loop(term, Nil, None)

    val root     = TypeRepr.of[E]
    val segments = segmentsOf(selector.asTerm)
    if segments.isEmpty
    then fail("Field selector must reference at least one field")

    val (_, rendered) = segments.foldLeft((root, List.empty[Expr[FieldSegment]])) { case ((owner, done), name) =>
      val (next, seg) = verifyField(owner.widen, name, selector.asTerm)
      (next, done :+ seg)
    }

    '{ Field[E, A](FieldRef(${ Expr.ofList(rendered) }.toVector)) }
  end impl
