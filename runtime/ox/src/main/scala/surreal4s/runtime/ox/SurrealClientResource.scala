package surreal4s.runtime.ox

import java.util.concurrent.{CompletableFuture, ExecutorService, Executors}

import scala.util.control.NonFatal

import ox.{supervised, useInScope}

import surreal4s.{Auth, ClientSettings, Observer, ObserverEvent, SurrealClient}

import OxInstances.given

object SurrealClientResource:

  def apply(settings: ClientSettings, observer: Option[Observer[Direct]] = None): Direct[SurrealClient[Direct, DirectFlow]] =
    connected(settings, authFetcher = None, observer)

  def withAuthProvider(
      settings: ClientSettings,
      authProvider: Direct[Auth],
      observer: Option[Observer[Direct]] = None,
  ): Direct[SurrealClient[Direct, DirectFlow]] =
    connected(settings, authFetcher = Some(() => CompletableFuture.supplyAsync(() => supervised(authProvider))), observer)

  private def connected(
      settings: ClientSettings,
      authFetcher: Option[() => CompletableFuture[Auth]],
      observer: Option[Observer[Direct]],
  ): Direct[SurrealClient[Direct, DirectFlow]] =
    val sink = observer.fold[ObserverEvent => Unit](_ => ())(sinkOf)

    useInScope[SurrealClient[Direct, DirectFlow]](
      SurrealClient.connectWithEventSink[Direct, DirectFlow](settings, observer, authFetcher, sink)
    )(_.close)

  private def sinkOf(observer: Observer[Direct]): Direct[ObserverEvent => Unit] =
    val executor = useInScope(observerThread())(_.shutdown())

    event =>
      try executor.execute(() => notify(observer, event))
      catch case NonFatal(_) => ()

  private def notify(observer: Observer[Direct], event: ObserverEvent): Unit =
    try supervised(observer.onEvent(event))
    catch case NonFatal(_) => ()

  private def observerThread(): ExecutorService =
    Executors.newSingleThreadExecutor { task =>
      val thread = Thread(task, "surreal4s-ox-observer")
      thread.setDaemon(true)
      thread
    }
