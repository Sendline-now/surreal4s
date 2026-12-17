package surreal4s

import scala.annotation.targetName

import surreal4s.internal.RpcParam
import surreal4s.sql.{Identifier, RenderedSql}
import surreal4s.codec.{CborReader, CborWriter, DecodingError, FieldNaming, FieldPath, SurrealCodec}

@annotation.implicitNotFound("this edge starts at ${EFrom}, but the path stands at ${At}")
sealed trait EdgeMatches[At, EFrom]

object EdgeMatches:
  private val cached: EdgeMatches[Any, Any] = new EdgeMatches[Any, Any] {}
  given same: [A] => EdgeMatches[A, A]      = cached.asInstanceOf[EdgeMatches[A, A]]

@annotation.implicitNotFound("this edge arrives at ${ETo}, but the next table is ${Target}")
sealed trait TargetMatches[ETo, Target]

object TargetMatches:
  private val cached: TargetMatches[Any, Any] = new TargetMatches[Any, Any] {}
  given same: [A] => TargetMatches[A, A]      = cached.asInstanceOf[TargetMatches[A, A]]

@annotation.implicitNotFound("bidirectional traversal (.both) requires an edge with identical source and target types, not ${From} and ${To}")
sealed trait SymmetricEdge[From, To]

object SymmetricEdge:
  private val cached: SymmetricEdge[Any, Any] = new SymmetricEdge[Any, Any] {}
  given same: [A] => SymmetricEdge[A, A]      = cached.asInstanceOf[SymmetricEdge[A, A]]

@annotation.implicitNotFound(
  "Cannot traverse from ${At} using ${Step}. After a node, table, or path, -> expects an Edge or EdgeStep starting from ${At}"
)
sealed trait NodeArrow[At, -Step]:
  type Out
  def fromTable(table: String, predicate: Option[Predicate[?]], naming: FieldNaming, step: Step): Out
  def fromRecords(ids: Vector[RecordId[At]], step: Step): Out
  def fromPath(root: GraphRoot, hops: Vector[RenderedHop], step: Step): Out

object NodeArrow:
  type Aux[At, -Step, O] = NodeArrow[At, Step] { type Out = O }

  given edgeStep: [At, EFrom, D, StepTo, EdgeIn, EdgeOut]
    => (
        EdgeMatches[At, EFrom]
  ) => Aux[At, EdgeStep[EFrom, D, StepTo, EdgeIn, EdgeOut], EdgePath[EdgeIn, D, EdgeOut, StepTo]] =
    new NodeArrow[At, EdgeStep[EFrom, D, StepTo, EdgeIn, EdgeOut]]:
      type Out = EdgePath[EdgeIn, D, EdgeOut, StepTo]

      def fromTable(table: String, predicate: Option[Predicate[?]], naming: FieldNaming, step: EdgeStep[EFrom, D, StepTo, EdgeIn, EdgeOut]): Out =
        EdgePath.fromRoot(
          root = GraphRoot.FromTable(table, predicate, naming),
          prefix = Vector.empty,
          finalEdge = step,
        )

      def fromRecords(ids: Vector[RecordId[At]], step: EdgeStep[EFrom, D, StepTo, EdgeIn, EdgeOut]): Out =
        EdgePath.fromRoot(
          root = GraphRoot.FromRecords(ids),
          prefix = Vector.empty,
          finalEdge = step,
        )

      def fromPath(root: GraphRoot, hops: Vector[RenderedHop], step: EdgeStep[EFrom, D, StepTo, EdgeIn, EdgeOut]): Out =
        EdgePath.fromRoot(root, hops, step)

@annotation.implicitNotFound(
  "Cannot traverse from edge arriving at ${StepTo} using ${Step}. After an edge, -> expects a Table or TableQuery for ${StepTo}"
)
sealed trait EdgeArrow[EdgeIn, Data, EdgeOut, StepTo, -Step]:
  type Out
  def apply(edgePath: EdgePath[EdgeIn, Data, EdgeOut, StepTo], step: Step): Out

object EdgeArrow:
  type Aux[EdgeIn, Data, EdgeOut, StepTo, -Step, O] = EdgeArrow[EdgeIn, Data, EdgeOut, StepTo, Step] { type Out = O }

  given nodeStep: [EdgeIn, Data, EdgeOut, StepTo, Target]
    => (
        TargetMatches[StepTo, Target]
  ) => Aux[EdgeIn, Data, EdgeOut, StepTo, NodeStep[Target], GraphPath[Target]] =
    new EdgeArrow[EdgeIn, Data, EdgeOut, StepTo, NodeStep[Target]]:
      type Out = GraphPath[Target]

      def apply(edgePath: EdgePath[EdgeIn, Data, EdgeOut, StepTo], target: NodeStep[Target]): Out =
        val targetHop = RenderedHop(
          arrow = edgePath.hops.last.arrow,
          table = target.nodeTableName,
          predicate = target.nodePredicate,
          naming = target.nodeNaming,
        )
        new GraphPath[Target](
          root = edgePath.root,
          hops = edgePath.hops :+ targetHop,
          targetTable = target.nodeTableName,
          naming = target.nodeNaming,
          codec = target.nodeCodec,
          isDistinct = false,
          sorts = Vector.empty,
          limitOpt = None,
          startOpt = None,
        )

enum EdgeDirection:
  case Out
  case In
  case Both

  private[surreal4s] def arrow: String =
    this match
      case Out  => "->"
      case In   => "<-"
      case Both => "<->"

  private[surreal4s] def reversed: EdgeDirection =
    this match
      case Out  => In
      case In   => Out
      case Both => Both

sealed trait EdgeStep[StepFrom, Data, StepTo, EdgeIn, EdgeOut]:
  private[surreal4s] def edgeName: String
  private[surreal4s] def edgeDirection: EdgeDirection
  private[surreal4s] def edgePredicate: Option[Predicate[Data]]
  private[surreal4s] def edgeNaming: FieldNaming
  private[surreal4s] def edgeCodec: SurrealCodec[Data]

  def filter(predicate: Predicate[Data]): EdgeStep[StepFrom, Data, StepTo, EdgeIn, EdgeOut] =
    val combined = edgePredicate.map(_ && predicate).getOrElse(predicate)
    new EdgeStep.Filtered[StepFrom, Data, StepTo, EdgeIn, EdgeOut](edgeName, edgeDirection, Some(combined), edgeNaming, edgeCodec)

  inline def where(inline expr: PredicateScope ?=> Data => Boolean): EdgeStep[StepFrom, Data, StepTo, EdgeIn, EdgeOut] =
    filter(Predicate.of[Data](expr))

  def reverse: EdgeStep[StepTo, Data, StepFrom, EdgeIn, EdgeOut] =
    new EdgeStep.Filtered[StepTo, Data, StepFrom, EdgeIn, EdgeOut](edgeName, edgeDirection.reversed, edgePredicate, edgeNaming, edgeCodec)

  def both(using SymmetricEdge[StepFrom, StepTo]): EdgeStep[StepFrom, Data, StepTo, EdgeIn, EdgeOut] =
    new EdgeStep.Filtered[StepFrom, Data, StepTo, EdgeIn, EdgeOut](edgeName, EdgeDirection.Both, edgePredicate, edgeNaming, edgeCodec)

object EdgeStep:
  private[surreal4s] final class Filtered[StepFrom, Data, StepTo, EdgeIn, EdgeOut](
      val edgeName: String,
      val edgeDirection: EdgeDirection,
      val edgePredicate: Option[Predicate[Data]],
      val edgeNaming: FieldNaming,
      val edgeCodec: SurrealCodec[Data],
  ) extends EdgeStep[StepFrom, Data, StepTo, EdgeIn, EdgeOut]

  given recordArrow: [A, EFrom, D, StepTo, EdgeIn, EdgeOut]
    => (
        EdgeMatches[A, EFrom]
  ) => RecordArrow.Aux[A, EdgeStep[EFrom, D, StepTo, EdgeIn, EdgeOut], EdgePath[EdgeIn, D, EdgeOut, StepTo]] =
    new RecordArrow[A, EdgeStep[EFrom, D, StepTo, EdgeIn, EdgeOut]]:
      type Out = EdgePath[EdgeIn, D, EdgeOut, StepTo]
      def apply(id: RecordId[A], step: EdgeStep[EFrom, D, StepTo, EdgeIn, EdgeOut]): Out =
        EdgePath.fromRoot(
          root = GraphRoot.FromRecord(id.table, id.key),
          prefix = Vector.empty,
          finalEdge = step,
        )

final class Edge[From, Data, To](
    val name: String,
    val naming: FieldNaming = FieldNaming.default,
)(using val codec: SurrealCodec[Data])
    extends EdgeStep[From, Data, To, From, To]:
  Identifier.validate(name): Unit
  private val forbiddenFields = codec.productFieldNames.intersect(Edge.ReservedFields)
  if forbiddenFields.nonEmpty then
    throw new IllegalArgumentException(
      s"Edge '$name' data model cannot declare reserved field(s) ${forbiddenFields.toVector.sorted.mkString(", ")}; edge metadata is returned in EdgeRecord"
    )

  private[surreal4s] def edgeName: String                       = name
  private[surreal4s] def edgeDirection: EdgeDirection           = EdgeDirection.Out
  private[surreal4s] def edgePredicate: Option[Predicate[Data]] = None
  private[surreal4s] def edgeNaming: FieldNaming                = naming
  private[surreal4s] def edgeCodec: SurrealCodec[Data]          = codec

  def withNaming(newNaming: FieldNaming): Edge[From, Data, To] =
    new Edge[From, Data, To](name, newNaming)

  inline def field[B](inline selector: Data => B): Field[Data, B] =
    Field.of[Data, B](selector)

  override def toString: String = s"Edge($name)"

object Edge:
  private[surreal4s] val ReservedFields: Set[String] = Set("id", "in", "out")

  final class Empty[Name <: String & Singleton] private[Edge] ():
    override def equals(other: Any): Boolean = other.isInstanceOf[Empty[?]]
    override def hashCode(): Int             = 0
    override def toString: String            = "Edge.Empty"

  object Empty:
    private val singleton: Empty[Nothing] = new Empty[Nothing]()

    def value[Name <: String & Singleton]: Empty[Name] =
      singleton.asInstanceOf[Empty[Name]]

    given codec: [Name <: String & Singleton] => SurrealCodec[Empty[Name]] =
      new SurrealCodec[Empty[Name]]:
        val typeName: String = "Edge.Empty"

        def encode(value: Empty[Name], writer: CborWriter, naming: FieldNaming): Unit =
          writer.writeMapHeader(0)

        def decode(reader: CborReader, path: FieldPath, naming: FieldNaming): Either[DecodingError, Empty[Name]] =
          reader.skipValue(path).map(_ => Empty.value[Name])

  def apply[From, Data, To](name: String, naming: FieldNaming = FieldNaming.default)(using SurrealCodec[Data]): Edge[From, Data, To] =
    new Edge[From, Data, To](name, naming)

  def label[From, To]: LabelBuilder[From, To] =
    LabelBuilder.any.asInstanceOf[LabelBuilder[From, To]]

  final class LabelBuilder[From, To] private[Edge] ():
    def apply[Name <: String & Singleton](name: Name): Edge[From, Empty[Name], To] =
      new Edge[From, Empty[Name], To](name)(using Empty.codec[Name])

  object LabelBuilder:
    private[Edge] val any: LabelBuilder[Any, Any] = new LabelBuilder[Any, Any]()

private[surreal4s] enum GraphRoot:
  case FromRecord(table: String, key: RecordKey)
  case FromRecords(ids: Vector[RecordId[?]])
  case FromTable(table: String, predicate: Option[Predicate[?]], naming: FieldNaming)

private[surreal4s] final case class RenderedHop(
    arrow: String,
    table: String,
    predicate: Option[Predicate[?]],
    naming: FieldNaming,
):
  def render(nextParam: SurrealValue => String): String =
    val escaped = Identifier.escape(table)
    predicate match
      case None       => s"$arrow$escaped"
      case Some(pred) =>
        val whereSql = pred.render(naming, nextParam)
        s"$arrow($escaped WHERE $whereSql)"

final class EdgePath[EdgeIn, Data, EdgeOut, StepTo] private[surreal4s] (
    private[surreal4s] val root: GraphRoot,
    private[surreal4s] val hops: Vector[RenderedHop],
    private[surreal4s] val edgeTable: String,
    private[surreal4s] val naming: FieldNaming,
    private[surreal4s] val codec: SurrealCodec[Data],
):
  @targetName("traverseNode")
  def ->[Step](step: Step)(using arrow: EdgeArrow[EdgeIn, Data, EdgeOut, StepTo, Step]): arrow.Out =
    arrow(this, step)

  private[surreal4s] def renderSql: RenderedSql =
    GraphCompiler.compile(root, hops, distinct = false, sorts = Vector.empty, limitOpt = None, startOpt = None, targetNaming = naming)

object EdgePath:
  private[surreal4s] def fromRoot[EFrom, Data, StepTo, EdgeIn, EdgeOut](
      root: GraphRoot,
      prefix: Vector[RenderedHop],
      finalEdge: EdgeStep[EFrom, Data, StepTo, EdgeIn, EdgeOut],
  ): EdgePath[EdgeIn, Data, EdgeOut, StepTo] =
    val hop = RenderedHop(
      arrow = finalEdge.edgeDirection.arrow,
      table = finalEdge.edgeName,
      predicate = finalEdge.edgePredicate,
      naming = finalEdge.edgeNaming,
    )
    new EdgePath[EdgeIn, Data, EdgeOut, StepTo](
      root = root,
      hops = prefix :+ hop,
      edgeTable = finalEdge.edgeName,
      naming = finalEdge.edgeNaming,
      codec = finalEdge.edgeCodec,
    )

final class GraphPath[A] private[surreal4s] (
    private[surreal4s] val root: GraphRoot,
    private[surreal4s] val hops: Vector[RenderedHop],
    private[surreal4s] val targetTable: String,
    private[surreal4s] val naming: FieldNaming,
    private[surreal4s] val codec: SurrealCodec[A],
    private[surreal4s] val isDistinct: Boolean,
    private[surreal4s] val sorts: Vector[Sort[A]],
    private[surreal4s] val limitOpt: Option[Int],
    private[surreal4s] val startOpt: Option[Int],
):
  def distinct: GraphPath[A] =
    if isDistinct
    then this
    else new GraphPath[A](root, hops, targetTable, naming, codec, isDistinct = true, sorts, limitOpt, startOpt)

  def orderBy(sort: Sort[A], more: Sort[A]*): GraphPath[A] =
    new GraphPath[A](root, hops, targetTable, naming, codec, isDistinct, sorts ++ (sort +: more), limitOpt, startOpt)

  def limit(count: Int): GraphPath[A] =
    require(count >= 0, "limit must be non-negative")
    new GraphPath[A](root, hops, targetTable, naming, codec, isDistinct, sorts, Some(count), startOpt)

  def start(offset: Int): GraphPath[A] =
    require(offset >= 0, "start offset must be non-negative")
    new GraphPath[A](root, hops, targetTable, naming, codec, isDistinct, sorts, limitOpt, Some(offset))

  @targetName("traverseEdge")
  def ->[Step](step: Step)(using arrow: NodeArrow[A, Step]): arrow.Out =
    if sorts.nonEmpty || limitOpt.isDefined || startOpt.isDefined then
      throw new IllegalStateException("Cannot continue traversing a GraphPath after applying orderBy, limit, or start")
    arrow.fromPath(root, hops, step)

  private[surreal4s] def renderSql: RenderedSql =
    GraphCompiler.compile(root, hops, isDistinct, sorts, limitOpt, startOpt, naming)

private[surreal4s] object GraphCompiler:
  def compile[A](
      root: GraphRoot,
      hops: Vector[RenderedHop],
      distinct: Boolean,
      sorts: Vector[Sort[A]],
      limitOpt: Option[Int],
      startOpt: Option[Int],
      targetNaming: FieldNaming,
  ): RenderedSql =
    val vars                               = Vector.newBuilder[(String, RpcParam)]
    var index                              = 0
    def nextParam(v: SurrealValue): String =
      val name = s"p$index"
      index += 1
      vars += (name -> RpcParam.value(v))
      s"$$$name"

    val baseSql =
      root match
        case GraphRoot.FromRecord(table, key)            =>
          val rootParam = nextParam(SurrealValue.RecordIdVal(table, key))
          val chain     = hops.map(_.render(nextParam)).mkString
          val expr      = s"$rootParam$chain"
          if distinct
          then s"SELECT * FROM array::distinct($expr)"
          else s"SELECT * FROM $expr"
        case GraphRoot.FromRecords(ids)                  =>
          val idsParam  = nextParam(SurrealValue.Arr(ids.map(id => SurrealValue.RecordIdVal(id.table, id.key))))
          val chain     = hops.map(_.render(nextParam)).mkString
          val flattened = s"array::flatten(SELECT VALUE $chain FROM $idsParam)"
          if distinct
          then s"SELECT * FROM array::distinct($flattened)"
          else s"SELECT * FROM $flattened"
        case GraphRoot.FromTable(table, predOpt, naming) =>
          val tableParam = nextParam(SurrealValue.Table(table))
          val chain      = hops.map(_.render(nextParam)).mkString
          val wherePart  = predOpt.map(p => s" WHERE ${p.render(naming, nextParam)}").getOrElse("")
          val flattened  = s"array::flatten(SELECT VALUE $chain FROM $tableParam$wherePart)"
          if distinct
          then s"SELECT * FROM array::distinct($flattened)"
          else s"SELECT * FROM $flattened"

    val sb = new StringBuilder(baseSql)
    if sorts.nonEmpty then
      sb.append(" ORDER BY "): Unit
      sb.append(sorts.map(_.render(targetNaming)).mkString(", ")): Unit
    limitOpt.foreach { lim =>
      sb.append(" LIMIT "): Unit
      sb.append(nextParam(SurrealValue.Int64(lim.toLong))): Unit
    }
    startOpt.foreach { st =>
      sb.append(" START "): Unit
      sb.append(nextParam(SurrealValue.Int64(st.toLong))): Unit
    }

    RenderedSql(sb.result(), vars.result(), unsafe = false)
  end compile
