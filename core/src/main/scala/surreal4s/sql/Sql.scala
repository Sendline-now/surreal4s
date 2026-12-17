package surreal4s.sql

import scala.quoted.*
import scala.annotation.{publicInBinary, targetName}

import surreal4s.*
import surreal4s.internal.RpcParam
import surreal4s.codec.{CborCodec, FieldNaming, SurrealEncoder}

private[surreal4s] final case class RenderedSql(
    text: String,
    vars: Vector[(String, RpcParam)],
    unsafe: Boolean,
)

private[sql] enum SqlPart:
  case Text(value: String)
  case Param(encode: FieldNaming => RpcParam)
  case FieldFrag(field: FieldRef)
  case PredFrag(predicate: Predicate[?])

final class Sql private (
    private val parts: Vector[SqlPart],
    val unsafe: Boolean,
):
  @targetName("concat")
  def ++(other: Sql): Sql =
    new Sql(parts ++ other.parts, unsafe || other.unsafe)

  private[surreal4s] def render(naming: FieldNaming = FieldNaming.default): RenderedSql =
    val sb      = new StringBuilder
    val vars    = Vector.newBuilder[(String, RpcParam)]
    val offsets = Array.newBuilder[Int]
    var idx     = 0

    def bind(value: RpcParam): String =
      if idx >= 4096
      then throw new IllegalArgumentException("Too many SQL parameters (maximum 4096)")
      val name = s"s4s_$idx"
      idx += 1
      vars += (name -> value)
      s"$$$name"

    parts.foreach {
      case SqlPart.Text(lit)      =>
        sb.append(lit): Unit
      case SqlPart.Param(enc)     =>
        offsets += sb.length
        sb.append(bind(enc(naming))): Unit
      case SqlPart.FieldFrag(ref) =>
        sb.append(ref.render(naming)): Unit
      case SqlPart.PredFrag(pred) =>
        pred.renderInto(
          sb,
          naming,
          v => {
            offsets += sb.length
            sb.append(bind(RpcParam.value(v))): Unit
          },
        )
    }

    val text = sb.result()
    if !unsafe
    then SqlGuard.check(text, offsets.result())
    RenderedSql(text, vars.result(), unsafe)
  end render

object Sql:
  val empty: Sql = new Sql(Vector.empty, unsafe = false)

  def unsafeRaw(text: String): Sql = new Sql(Vector(SqlPart.Text(text)), unsafe = true)

  def join(parts: Iterable[Sql], delimiter: Sql): Sql =
    parts.reduceOption(_ ++ delimiter ++ _).getOrElse(empty)

  def parameter[A](value: A)(using enc: SurrealEncoder[A]): Sql =
    new Sql(
      Vector(
        SqlPart.Param(naming => RpcParam.raw(CborCodec.encode(value, naming)))
      ),
      unsafe = false,
    )

  def table[A](t: Table[A]): Sql =
    new Sql(Vector(SqlPart.Param(_ => RpcParam.value(SurrealValue.Table(t.name)))), unsafe = false)

  def recordId[A](id: RecordId[A]): Sql =
    new Sql(Vector(SqlPart.Param(_ => RpcParam.value(SurrealValue.RecordIdVal(id.table, id.key)))), unsafe = false)

  def recordRange[A](range: RecordRange[A]): Sql =
    new Sql(Vector(SqlPart.Param(_ => RpcParam.value(SurrealValue.RecordRangeVal(range.table, range.start, range.end)))), unsafe = false)

  def field[E, A](f: Field[E, A]): Sql =
    new Sql(Vector(SqlPart.FieldFrag(f.ref)), unsafe = false)

  def predicate[E](p: Predicate[E]): Sql =
    new Sql(Vector(SqlPart.PredFrag(p)), unsafe = false)

  def identifier(id: Identifier): Sql =
    new Sql(Vector(SqlPart.Text(id.escaped)), unsafe = false)

  @publicInBinary
  private[sql] def interpolate(context: StringContext, args: Seq[Sql]): Sql =
    val bld   = Vector.newBuilder[SqlPart]
    val iter  = context.parts.iterator
    val first = iter.next()
    if first.nonEmpty
    then bld += SqlPart.Text(first)
    args.foreach { arg =>
      bld ++= arg.parts
      val next = iter.next()
      if next.nonEmpty
      then bld += SqlPart.Text(next)
    }
    new Sql(bld.result(), args.exists(_.unsafe))

  def build(context: Expr[StringContext], args: Expr[Seq[Any]])(using Quotes): Expr[Sql] =
    import quotes.reflect.*

    context match
      case '{ StringContext(${ Varargs(parts) }*) } =>
        parts.foreach(_.valueOrAbort)
      case _                                        =>
        report.errorAndAbort("Expected a literal SQL StringContext")

    val fieldSym = TypeRepr.of[Field[Any, Any]].typeSymbol

    val params = args match
      case Varargs(values) =>
        values.map { expr =>
          val widened = expr.asTerm.tpe.widen
          widened match
            case AppliedType(tycon, List(eTpe, aTpe)) if tycon.typeSymbol == fieldSym =>
              eTpe.asType match
                case '[e] =>
                  aTpe.asType match
                    case '[a] => '{ Sql.field[e, a](${ expr.asExprOf[Field[e, a]] }) }
            case _                                                                    =>
              expr match
                case '{ $s: Sql }            => s
                case '{ $t: Table[a] }       => '{ Sql.table[a]($t) }
                case '{ $id: RecordId[a] }   => '{ Sql.recordId[a]($id) }
                case '{ $r: RecordRange[a] } => '{ Sql.recordRange[a]($r) }
                case '{ $p: Predicate[e] }   => '{ Sql.predicate[e]($p) }
                case '{ $id: Identifier }    => '{ Sql.identifier($id) }
                case _                       =>
                  widened.asType match
                    case '[w] =>
                      Expr.summon[SurrealEncoder[w]] match
                        case Some(enc) => '{ Sql.parameter[w](${ expr.asExprOf[w] })(using $enc) }
                        case None      => report.errorAndAbort(s"Missing SurrealEncoder[${Type.show[w]}] for sql\"...\" parameter", expr)
        }
      case _               =>
        report.errorAndAbort("Expected SQL arguments")

    '{ Sql.interpolate($context, ${ Expr.ofSeq(params) }) }
  end build

extension (inline context: StringContext) inline def sql(inline args: Any*): Sql = ${ Sql.build('context, 'args) }
