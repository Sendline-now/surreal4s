package surreal4s.runtime.cats

import cats.effect.std.Dispatcher
import cats.effect.kernel.{Async, Resource}

import surreal4s.{Auth, ClientSettings, Observer, ObserverEvent, SurrealClient}

import CatsInstances.given

object SurrealClientResource:

  def apply[F[*]](
      settings: ClientSettings,
      observer: Option[Observer[F]] = None,
  )(using F: Async[F]): Resource[F, SurrealClient[F, CatsStream[F]]] =
    observer match
      case None      =>
        Resource.make(SurrealClient.connect[F, CatsStream[F]](settings, None))(_.close)
      case Some(obs) =>
        Dispatcher.sequential[F].flatMap { dispatcher =>
          val sink = makeEventSink(dispatcher, obs)
          Resource.make(
            SurrealClient.connectWithEventSink[F, CatsStream[F]](
              settings = settings,
              observer = Some(obs),
              authFetcher = None,
              transportEventSink = sink,
            )
          )(_.close)
        }

  def withAuthProvider[F[*]](
      settings: ClientSettings,
      authProvider: F[Auth],
      observer: Option[Observer[F]] = None,
  )(using F: Async[F]): Resource[F, SurrealClient[F, CatsStream[F]]] =
    Dispatcher.parallel[F].flatMap { dispatcher =>
      val sink = observer.map(makeEventSink(dispatcher, _)).getOrElse((_: ObserverEvent) => ())
      Resource.make(
        SurrealClient.connectWithEventSink[F, CatsStream[F]](
          settings = settings,
          observer = observer,
          authFetcher = Some(() => dispatcher.unsafeToCompletableFuture(authProvider)),
          transportEventSink = sink,
        )
      )(_.close)
    }

  private def makeEventSink[F[*]](dispatcher: Dispatcher[F], observer: Observer[F])(using F: Async[F]): ObserverEvent => Unit =
    ev =>
      try dispatcher.unsafeRunAndForget(F.handleErrorWith(observer.onEvent(ev))(_ => F.unit))
      catch case _: Throwable => ()
