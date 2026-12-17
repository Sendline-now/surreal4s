package surreal4s.codec.internal

import scala.quoted.*

object CodecDefaultsMacro:
  inline def defaultsOf[A]: Array[Option[() => Any]] =
    ${ defaultsImpl[A] }

  def defaultsImpl[A: Type](using Quotes): Expr[Array[Option[() => Any]]] =
    import quotes.reflect.*

    val tpe = TypeRepr.of[A].dealias
    val sym = tpe.typeSymbol
    if !sym.isClassDef then return '{ Array.empty[Option[() => Any]] }

    val ctorParams = sym.primaryConstructor.paramSymss.find(ps => ps.nonEmpty && !ps.head.isTypeParam).getOrElse(Nil)
    val companion  = sym.companionModule
    if !companion.exists then return '{ Array.fill(${ Expr(ctorParams.size) })(Option.empty[() => Any]) }

    val compClass = companion.moduleClass
    val compRef   = Ref(companion)
    val typeArgs  = tpe match
      case AppliedType(_, args) => args
      case _                    => Nil

    val entries: List[Expr[Option[() => Any]]] = ctorParams.zipWithIndex.map { case (param, idx) =>
      if !param.flags.is(Flags.HasDefault) then '{ None }
      else
        val n     = idx + 1
        val found =
          compClass
            .methodMember(s"$$lessinit$$greater$$default$$$n")
            .headOption
            .orElse(compClass.methodMember(s"<init>$$default$$$n").headOption)
            .orElse(compClass.methodMember(s"apply$$default$$$n").headOption)
        found match
          case None          => '{ None }
          case Some(methSym) =>
            val sel  = Select(compRef, methSym)
            val app  = if typeArgs.nonEmpty && methSym.paramSymss.headOption.exists(_.exists(_.isTypeParam)) then TypeApply(sel, typeArgs.map(Inferred(_))) else sel
            val call = app.asExprOf[Any]
            '{ Some(() => $call) }
    }

    '{ Array(${ Varargs(entries) }*) }
  end defaultsImpl
