package surreal4s

import scala.quoted.*
import scala.annotation.publicInBinary

import surreal4s.codec.{CborCodec, SurrealEncoder}

@publicInBinary private[surreal4s] object PredicateMacro:

  def encodeValue[A](value: A)(using enc: SurrealEncoder[A]): SurrealValue =
    CborCodec.decodeValue(CborCodec.encode(value)).fold(err => throw new IllegalArgumentException(err.message), identity)

  def impl[E: Type](expr: Expr[PredicateScope ?=> E => Boolean])(using Quotes): Expr[Predicate[E]] =
    import quotes.reflect.*

    def fail(message: String): Nothing = report.errorAndAbort(message)

    def unwrap(term: Term): Term =
      term match
        case Inlined(_, _, inner) => unwrap(inner)
        case Typed(inner, _)      => unwrap(inner)
        case Block(Nil, inner)    => unwrap(inner)
        case other                => other

    def unwrapComparable(term: Term): Term =
      unwrap(term) match
        case Apply(Select(_, "augmentString"), List(inner))                     => unwrapComparable(inner)
        case Apply(Ident("augmentString"), List(inner))                         => unwrapComparable(inner)
        case Apply(Select(_, "StringOps"), List(inner))                         => unwrapComparable(inner)
        case Apply(Apply(TypeApply(Select(_, "mkOrderingOps"), _), List(i)), _) => unwrapComparable(i)
        case Apply(Apply(Select(_, "mkOrderingOps"), List(i)), _)               => unwrapComparable(i)
        case other                                                              => other

    def extractEntityLambda(term: Term): (Symbol, Term) =
      unwrap(term) match
        case Lambda(List(scopeParam), body) if scopeParam.tpt.tpe <:< TypeRepr.of[PredicateScope] =>
          unwrap(body) match
            case Lambda(List(entityParam), inner) => (entityParam.symbol, inner)
            case other                            => fail(s"Expected predicate lambda such as _.field === value, got: ${other.show}")
        case Lambda(List(entityParam), inner)                                                     =>
          (entityParam.symbol, inner)
        case other                                                                                =>
          fail(s"Expected predicate lambda such as _.field === value, got: ${other.show}")

    def tryCollectFieldNames(term: Term, entitySym: Symbol): Option[List[String]] =
      def collect(cur: Term, acc: List[String]): Option[List[String]] =
        unwrap(cur) match
          case Select(qual, name)                  => collect(qual, name :: acc)
          case id: Ident if id.symbol == entitySym => Some(acc)
          case _                                   => None
      collect(term, Nil).filter(_.nonEmpty)

    def buildFieldRef(names: List[String]): Expr[FieldRef] =
      val (_, segs) = names.foldLeft((TypeRepr.of[E], List.empty[Expr[FieldSegment]])) { case ((owner, done), name) =>
        val sym = owner.widen.typeSymbol
        sym.caseFields.find(_.name == name) match
          case Some(member) =>
            (owner.widen.memberType(member), done :+ '{ FieldSegment.Derived(${ Expr(name) }) })
          case None         =>
            val known =
              if sym.caseFields.isEmpty
              then "it is not a case class"
              else s"its fields are ${sym.caseFields.map(_.name).mkString(", ")}"
            fail(s"'$name' is not a field of ${sym.name} ($known)")
      }
      '{ FieldRef(${ Expr.ofList(segs) }.toVector) }

    def extractFieldRef(term: Term, entitySym: Symbol): Expr[FieldRef] =
      tryCollectFieldNames(term, entitySym) match
        case Some(names) => buildFieldRef(names)
        case None        =>
          fail(s"Left-hand side of predicate must be a case-class field selector such as _.field, got: ${term.show}")

    def encodeTerm(term: Term): Expr[SurrealValue] =
      term.tpe.widen.asType match
        case '[t] =>
          Expr.summon[SurrealEncoder[t]] match
            case Some(enc) => '{ PredicateMacro.encodeValue[t](${ term.asExprOf[t] })(using $enc) }
            case None      => fail(s"No SurrealEncoder[${Type.show[t]}] found for predicate value: ${term.show}")

    def encodeSeqTerm(term: Term, elemType: TypeRepr): Expr[Vector[SurrealValue]] =
      elemType.widen.asType match
        case '[t] =>
          Expr.summon[SurrealEncoder[t]] match
            case Some(enc) => '{ ${ term.asExprOf[Seq[t]] }.toVector.map(v => PredicateMacro.encodeValue[t](v)(using $enc)) }
            case None      => fail(s"No SurrealEncoder[${Type.show[t]}] found for predicate collection: ${term.show}")

    def compileBody(term: Term, entitySym: Symbol): Expr[Predicate[E]] =
      unwrap(term) match
        case Apply(Select(lhs, "&&"), List(rhs))                                                =>
          '{ Predicate.And[E](${ compileBody(lhs, entitySym) }, ${ compileBody(rhs, entitySym) }) }
        case Apply(Select(lhs, "||"), List(rhs))                                                =>
          '{ Predicate.Or[E](${ compileBody(lhs, entitySym) }, ${ compileBody(rhs, entitySym) }) }
        case Select(inner, "unary_!")                                                           =>
          '{ Predicate.Not[E](${ compileBody(inner, entitySym) }) }
        case Apply(Apply(TypeApply(Apply(Apply(Ident("==="), List(lhs)), _), _), List(rhs)), _) =>
          '{ Predicate.Eq[E](${ extractFieldRef(lhs, entitySym) }, ${ encodeTerm(rhs) }) }
        case Apply(Apply(TypeApply(Apply(Apply(Ident("=!="), List(lhs)), _), _), List(rhs)), _) =>
          '{ Predicate.Ne[E](${ extractFieldRef(lhs, entitySym) }, ${ encodeTerm(rhs) }) }
        case Apply(Apply(TypeApply(Select(_, "==="), _), List(lhs)), List(rhs))                 =>
          '{ Predicate.Eq[E](${ extractFieldRef(lhs, entitySym) }, ${ encodeTerm(rhs) }) }
        case Apply(Apply(Apply(TypeApply(Ident("==="), _), List(lhs)), _), List(rhs))           =>
          '{ Predicate.Eq[E](${ extractFieldRef(lhs, entitySym) }, ${ encodeTerm(rhs) }) }
        case Apply(Apply(Apply(TypeApply(Ident("in"), List(tpt)), List(lhs)), _), List(rhs))    =>
          '{ Predicate.In[E](${ extractFieldRef(lhs, entitySym) }, ${ encodeSeqTerm(rhs, tpt.tpe) }) }
        case Apply(Apply(Apply(Ident("in"), List(lhs)), _), List(rhs))                          =>
          '{ Predicate.In[E](${ extractFieldRef(lhs, entitySym) }, ${ encodeSeqTerm(rhs, lhs.tpe) }) }
        case Apply(Apply(TypeApply(Ident("isNone"), _), List(lhs)), _)                          =>
          '{ Predicate.IsNone[E](${ extractFieldRef(lhs, entitySym) }) }
        case Apply(Apply(Ident("isNone"), List(lhs)), _)                                        =>
          '{ Predicate.IsNone[E](${ extractFieldRef(lhs, entitySym) }) }
        case Apply(Apply(TypeApply(Ident("isNull"), _), List(lhs)), _)                          =>
          '{ Predicate.IsNull[E](${ extractFieldRef(lhs, entitySym) }) }
        case Apply(Apply(Ident("isNull"), List(lhs)), _)                                        =>
          '{ Predicate.IsNull[E](${ extractFieldRef(lhs, entitySym) }) }
        case Apply(Select(lhs, op @ ("<" | "<=" | ">" | ">=")), List(rhs))                      =>
          val field = extractFieldRef(unwrapComparable(lhs), entitySym)
          val value = encodeTerm(rhs)
          op match
            case "<"  => '{ Predicate.Lt[E]($field, $value) }
            case "<=" => '{ Predicate.Lte[E]($field, $value) }
            case ">"  => '{ Predicate.Gt[E]($field, $value) }
            case ">=" => '{ Predicate.Gte[E]($field, $value) }
        case other                                                                              =>
          if other.tpe.widen =:= TypeRepr.of[Boolean] then
            tryCollectFieldNames(other, entitySym) match
              case Some(names) =>
                '{ Predicate.Eq[E](${ buildFieldRef(names) }, SurrealValue.Bool(true)) }
              case None        =>
                matchExtensionCall(other, entitySym)
          else matchExtensionCall(other, entitySym)
    end compileBody

    def matchExtensionCall(term: Term, entitySym: Symbol): Expr[Predicate[E]] =
      def collectApplies(cur: Term, args: List[List[Term]]): (Term, List[List[Term]]) =
        cur match
          case Apply(fn, as)    => collectApplies(fn, as :: args)
          case TypeApply(fn, _) => collectApplies(fn, args)
          case _                => (cur, args)

      val (base, argLists) = collectApplies(term, Nil)
      val fnName           = base match
        case Ident(n)     => n
        case Select(_, n) => n
        case _            => ""

      fnName match
        case "===" | "scopeEq" | "equalTo" if argLists.size >= 3    =>
          val lhs = argLists.head.head
          val rhs = argLists(2).head
          '{ Predicate.Eq[E](${ extractFieldRef(lhs, entitySym) }, ${ encodeTerm(rhs) }) }
        case "=!=" | "scopeNe" | "notEqualTo" if argLists.size >= 3 =>
          val lhs = argLists.head.head
          val rhs = argLists(2).head
          '{ Predicate.Ne[E](${ extractFieldRef(lhs, entitySym) }, ${ encodeTerm(rhs) }) }
        case "in" if argLists.size >= 3                             =>
          val lhs = argLists.head.head
          val rhs = argLists(2).head
          '{ Predicate.In[E](${ extractFieldRef(lhs, entitySym) }, ${ encodeSeqTerm(rhs, lhs.tpe) }) }
        case "isNone" | "nullableIsNone" if argLists.nonEmpty       =>
          val lhs = argLists.head.head
          '{ Predicate.IsNone[E](${ extractFieldRef(lhs, entitySym) }) }
        case "isNull" | "nullableIsNull" if argLists.nonEmpty       =>
          val lhs = argLists.head.head
          '{ Predicate.IsNull[E](${ extractFieldRef(lhs, entitySym) }) }
        case _                                                      =>
          fail(
            s"Unsupported predicate expression: ${term.show}. " +
              "Supported operators: ===, =!=, equalTo, notEqualTo, <, <=, >, >=, in, isNone, isNull, &&, ||, !, and bare Boolean fields"
          )
    end matchExtensionCall

    val (entitySym, body) = extractEntityLambda(expr.asTerm)
    compileBody(body, entitySym)
  end impl
