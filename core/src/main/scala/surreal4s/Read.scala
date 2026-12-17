package surreal4s

import surreal4s.codec.FieldNaming

final case class StatementResult(
    index: Int,
    time: String,
    statementType: Option[String],
    outcome: Either[SurrealError.ServerError, SurrealValue],
)

trait Read[F[*], S[*], A]:
  def withOptions(options: QueryOptions): Read[F, S, A]
  def withNaming(naming: FieldNaming): Read[F, S, A]

  def all: F[Vector[A]]
  def one: F[A]
  def option: F[Option[A]]
  def first: F[Option[A]]
  def value: F[A]
  def stream(using Streamable[S, A]): S[A]
  def provisionalStream(using Streamable[S, A]): S[A]

trait TableRead[F[*], S[*], A] extends Read[F, S, Record[A]]:
  def filter(predicate: Predicate[A]): TableRead[F, S, A]
  inline def where(inline expr: PredicateScope ?=> A => Boolean): TableRead[F, S, A] =
    filter(Predicate.of[A](expr))
  def orderBy(sort: Sort[A], more: Sort[A]*): TableRead[F, S, A]
  def limit(count: Int): TableRead[F, S, A]
  def start(offset: Int): TableRead[F, S, A]
  def pagedStream(pageSize: Int = 1000)(using Streamable[S, Record[A]]): S[Record[A]]
  override def withOptions(options: QueryOptions): TableRead[F, S, A]
  override def withNaming(naming: FieldNaming): TableRead[F, S, A]
