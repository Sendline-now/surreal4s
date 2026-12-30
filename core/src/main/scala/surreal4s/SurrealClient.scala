package surreal4s

import java.util.UUID
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{CompletableFuture, ConcurrentLinkedQueue}

import scala.concurrent.duration.FiniteDuration

import surreal4s.sql.Sql
import surreal4s.codec.{SurrealCodec, SurrealDecoder, SurrealEncoder}
import surreal4s.internal.{SurrealClientImpl, Transport, WebSocketTransport}

trait SurrealOps[F[*], S[*]]:
  def select[A](table: Table[A]): TableRead[F, S, A]
  def select[A](query: TableQuery[A]): TableRead[F, S, A]
  def select[A](id: RecordId[A])(using SurrealDecoder[A]): F[Option[Record[A]]]
  def select[A](range: RecordRange[A])(using SurrealDecoder[A]): Read[F, S, Record[A]]
  def select[A](path: GraphPath[A]): Read[F, S, Record[A]]
  def select[EdgeIn, Data, EdgeOut, StepTo](edges: EdgePath[EdgeIn, Data, EdgeOut, StepTo]): Read[F, S, EdgeRecord[EdgeIn, Data, EdgeOut]]

  def create[A](table: Table[A], value: A): F[Record[A]]
  def create[A](id: RecordId[A], value: A)(using SurrealCodec[A]): F[Record[A]]
  def insert[A](table: Table[A], values: Seq[A]): F[Vector[Record[A]]]
  def update[A](id: RecordId[A], value: A)(using SurrealCodec[A]): F[Option[Record[A]]]
  def patch[A](id: RecordId[A], update: Update[A])(using SurrealDecoder[A]): F[Option[Record[A]]]
  def upsert[A](id: RecordId[A], value: A)(using SurrealCodec[A]): F[Record[A]]
  def delete[A](id: RecordId[A])(using SurrealDecoder[A]): F[Option[Record[A]]]
  def delete[A](range: RecordRange[A])(using SurrealDecoder[A]): F[Vector[Record[A]]]
  def deleteAll[A](table: Table[A]): F[Unit]

  def relate[From, Data, To](
      from: RecordId[From],
      edge: Edge[From, Data, To],
      to: RecordId[To],
      data: Data,
  ): F[EdgeRecord[From, Data, To]]

  def relate[From, Name <: String & Singleton, To](
      from: RecordId[From],
      edge: Edge[From, Edge.Empty[Name], To],
      to: RecordId[To],
  ): F[EdgeRecord[From, Edge.Empty[Name], To]]

  def unrelate[From, Data, To](
      from: RecordId[From],
      edge: Edge[From, Data, To],
      to: RecordId[To],
  ): F[Unit]

  def query[A](sql: Sql)(using SurrealDecoder[A]): Read[F, S, A]
  def execute(sql: Sql): F[Unit]
  def queryRaw(sql: Sql): F[Vector[StatementResult]]
  def info[A](using SurrealDecoder[A]): F[Option[A]]

trait SurrealConnectionOps[F[*], S[*]] extends SurrealOps[F, S]:
  def run[A](function: String, args: SurrealValue*)(using SurrealDecoder[A]): F[A]
  def run[A](function: String, version: String, args: SurrealValue*)(using SurrealDecoder[A]): F[A]

  def transaction[A](options: TransactionOptions = TransactionOptions.default)(body: SurrealTransaction[F, S] => F[A]): F[A]

  def live[A](table: Table[A]): LiveRead[F, S, A]
  def live[A](query: TableQuery[A]): LiveRead[F, S, A]
  def liveQuery[A](sql: Sql)(using SurrealDecoder[A]): LiveRead[F, S, A]

trait SurrealSession[F[*], S[*]] extends SurrealConnectionOps[F, S]:
  def sessionId: UUID
  def use(namespace: Option[String], database: Option[String]): F[Unit]
  def signin(auth: Auth): F[Tokens]
  def signup(auth: Auth.Record): F[Tokens]
  def authenticate(token: String): F[Unit]
  def invalidate: F[Unit]
  def set[A](name: String, value: A)(using SurrealEncoder[A]): F[Unit]
  def unset(name: String): F[Unit]
  def reset: F[Unit]

trait SurrealClient[F[*], S[*]] extends SurrealConnectionOps[F, S]:
  def settings: ClientSettings
  def version: F[ServerVersion]
  def ping: F[Boolean]
  def pingOrRaise(timeout: FiniteDuration): F[Unit]
  def withSession[A](clone: Boolean = false)(body: SurrealSession[F, S] => F[A]): F[A]
  def close: F[Unit]

object SurrealClient:
  private val MaxQueuedEvents: Int = 1024

  def connect[F[*], S[*]](
      settings: ClientSettings,
      observer: Option[Observer[F]] = None,
      authFetcher: Option[() => CompletableFuture[Auth]] = None,
  )(using F: Effect[F], S: StreamBridge[F, S]): F[SurrealClient[F, S]] =
    observer match
      case None      =>
        F.map(
          F.fromCompletableFuture(WebSocketTransport.connect(settings, authFetcher, _ => ()))
        )(transport => new SurrealClientImpl[F, S](transport, Observer.noop[F], () => F.unit))
      case Some(obs) =>
        val queue            = new ConcurrentLinkedQueue[ObserverEvent]()
        val size             = new AtomicInteger(0)
        val sink             = (ev: ObserverEvent) =>
          if size.incrementAndGet() <= MaxQueuedEvents then queue.offer(ev): Unit
          else size.decrementAndGet(): Unit
        def drain(): F[Unit] =
          F.tailRecM(()) { _ =>
            F.suspend {
              val next = queue.poll()
              if next == null then F.pure(Right(()))
              else
                size.decrementAndGet(): Unit
                F.map(F.handleErrorWith(obs.onEvent(next))(_ => F.unit))(_ => Left(()))
            }
          }
        F.flatMap(F.fromCompletableFuture(WebSocketTransport.connect(settings, authFetcher, sink))) { transport =>
          F.map(drain())(_ => new SurrealClientImpl[F, S](transport, obs, drain))
        }

  private[surreal4s] def connectWithEventSink[F[*], S[*]](
      settings: ClientSettings,
      observer: Option[Observer[F]],
      authFetcher: Option[() => CompletableFuture[Auth]],
      transportEventSink: ObserverEvent => Unit,
  )(using F: Effect[F], S: StreamBridge[F, S]): F[SurrealClient[F, S]] =
    val obs = observer.getOrElse(Observer.noop[F])
    F.map(
      F.fromCompletableFuture(WebSocketTransport.connect(settings, authFetcher, transportEventSink))
    )(transport => new SurrealClientImpl[F, S](transport, obs, () => F.unit))

  private[surreal4s] def fromTransport[F[*], S[*]](
      transport: Transport,
      observer: Option[Observer[F]] = None,
      drainTransportEvents: () => F[Unit] = null,
  )(using F: Effect[F], S: StreamBridge[F, S]): SurrealClient[F, S] =
    val drain = if drainTransportEvents == null then () => F.unit else drainTransportEvents
    new SurrealClientImpl[F, S](transport, observer.getOrElse(Observer.noop[F]), drain)
