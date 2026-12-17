package surreal4s

import java.util.UUID

import scala.annotation.targetName

import surreal4s.sql.Identifier
import surreal4s.codec.{FieldNaming, SurrealCodec}

sealed trait NodeStep[A]:
  private[surreal4s] def nodeTableName: String
  private[surreal4s] def nodePredicate: Option[Predicate[A]]
  private[surreal4s] def nodeNaming: FieldNaming
  private[surreal4s] def nodeCodec: SurrealCodec[A]

final class Table[A](
    val name: String,
    val naming: FieldNaming = FieldNaming.default,
)(using val codec: SurrealCodec[A])
    extends NodeStep[A]:
  Identifier.validate(name): Unit
  if codec.productFieldNames.contains("id") then
    throw new IllegalArgumentException(
      s"Table '$name' model cannot declare an 'id' field; SurrealDB record IDs are returned in Record[A].id"
    )

  private[surreal4s] def nodeTableName: String               = name
  private[surreal4s] def nodePredicate: Option[Predicate[A]] = None
  private[surreal4s] def nodeNaming: FieldNaming             = naming
  private[surreal4s] def nodeCodec: SurrealCodec[A]          = codec

  def id(key: RecordKey): RecordId[A] = RecordId.withTableNaming[A](name, key, naming)
  def id(key: String): RecordId[A]    = RecordId.withTableNaming[A](name, RecordKey.Str(key), naming)
  def id(key: Long): RecordId[A]      = RecordId.withTableNaming[A](name, RecordKey.Int64(key), naming)
  def id(key: Int): RecordId[A]       = RecordId.withTableNaming[A](name, RecordKey.Int64(key.toLong), naming)
  def id(key: UUID): RecordId[A]      = RecordId.withTableNaming[A](name, RecordKey.Uuid(key), naming)

  def ids(first: RecordId[A], rest: RecordId[A]*): RecordIds[A] =
    RecordIds[A](first +: rest.toVector)

  def range(start: Bound[RecordKey], end: Bound[RecordKey]): RecordRange[A] =
    RecordRange.withTableNaming[A](name, start, end, naming)

  def withNaming(newNaming: FieldNaming): Table[A] =
    new Table[A](name, newNaming)

  inline def field[B](inline selector: A => B): Field[A, B] =
    Field.of[A, B](selector)

  def filter(predicate: Predicate[A]): TableQuery[A] =
    TableQuery(this, Some(predicate))

  inline def where(inline expr: PredicateScope ?=> A => Boolean): TableQuery[A] =
    TableQuery(this, Some(Predicate.of[A](expr)))

  @targetName("traverseEdge")
  def ->[Step](step: Step)(using arrow: NodeArrow[A, Step]): arrow.Out =
    arrow.fromTable(name, None, naming, step)

  override def toString: String = s"Table($name)"

object Table:
  def apply[A](name: String, naming: FieldNaming = FieldNaming.default)(using SurrealCodec[A]): Table[A] =
    new Table[A](name, naming)

final case class RecordIds[A](ids: Vector[RecordId[A]]):
  require(ids.nonEmpty, "RecordIds requires at least one RecordId")

  @targetName("traverseEdge")
  def ->[Step](step: Step)(using arrow: NodeArrow[A, Step]): arrow.Out =
    arrow.fromRecords(ids, step)

final case class TableQuery[A](
    table: Table[A],
    predicate: Option[Predicate[A]] = None,
) extends NodeStep[A]:

  private[surreal4s] def nodeTableName: String               = table.name
  private[surreal4s] def nodePredicate: Option[Predicate[A]] = predicate
  private[surreal4s] def nodeNaming: FieldNaming             = table.naming
  private[surreal4s] def nodeCodec: SurrealCodec[A]          = table.codec

  def filter(next: Predicate[A]): TableQuery[A] =
    predicate match
      case Some(existing) => copy(predicate = Some(existing && next))
      case None           => copy(predicate = Some(next))

  inline def where(inline expr: PredicateScope ?=> A => Boolean): TableQuery[A] =
    filter(Predicate.of[A](expr))

  @targetName("traverseEdge")
  def ->[Step](step: Step)(using arrow: NodeArrow[A, Step]): arrow.Out =
    arrow.fromTable(table.name, predicate, table.naming, step)
