package surreal4s.zio

import java.util.concurrent.CompletableFuture

import zio.{Runtime, Scope, Task, Unsafe, ZIO, ZLayer}

import surreal4s.{Auth, ClientSettings, Observer, ObserverEvent, SurrealClient}

import ZioInstances.given

object SurrealClientResource:

  def apply(
      settings: ClientSettings,
      observer: Option[Observer[Task]] = None,
  ): ZIO[Scope, Throwable, SurrealClient[Task, ZioStream]] =
    ZIO.runtime[Any].flatMap { runtime =>
      val sink = makeEventSink(runtime, observer)
      ZIO.acquireRelease(
        SurrealClient.connectWithEventSink[Task, ZioStream](settings, observer, None, sink)
      )(_.close.orDie)
    }

  def withAuthProvider(
      settings: ClientSettings,
      authProvider: Task[Auth],
      observer: Option[Observer[Task]] = None,
  ): ZIO[Scope, Throwable, SurrealClient[Task, ZioStream]] =
    ZIO.runtime[Any].flatMap { runtime =>
      val sink                                   = makeEventSink(runtime, observer)
      val fetcher: () => CompletableFuture[Auth] = () =>
        val fut = new CompletableFuture[Auth]()
        Unsafe.unsafe { implicit unsafe =>
          val fiber = runtime.unsafe.fork(authProvider)
          fiber.unsafe.addObserver { exit =>
            exit.foldExit(
              cause => fut.completeExceptionally(cause.squash): Unit,
              value => fut.complete(value): Unit,
            )
          }
        }
        fut
      ZIO.acquireRelease(
        SurrealClient.connectWithEventSink[Task, ZioStream](settings, observer, Some(fetcher), sink)
      )(_.close.orDie)
    }

  def layer(
      settings: ClientSettings,
      observer: Option[Observer[Task]] = None,
  ): ZLayer[Any, Throwable, SurrealClient[Task, ZioStream]] =
    ZLayer.scoped(apply(settings, observer))

  private def makeEventSink(runtime: Runtime[Any], observer: Option[Observer[Task]]): ObserverEvent => Unit =
    observer match
      case None      => _ => ()
      case Some(obs) =>
        ev =>
          try
            Unsafe.unsafe { implicit unsafe =>
              runtime.unsafe.fork(obs.onEvent(ev).ignore): Unit
            }
          catch case _: Throwable => ()
