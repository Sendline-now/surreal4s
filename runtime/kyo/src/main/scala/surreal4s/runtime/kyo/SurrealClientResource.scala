package surreal4s.runtime.kyo

import java.util.concurrent.{CompletableFuture, ExecutorService, Executors}

import scala.concurrent.duration.*

import kyo.{<, Abort, AllowUnsafe, Async, Duration, KyoApp, Scope, Sync}

import surreal4s.{Auth, ClientSettings, Observer, ObserverEvent, SurrealClient}

import KyoInstances.given

object SurrealClientResource:

  private given AllowUnsafe = AllowUnsafe.embrace.danger

  def apply(
      settings: ClientSettings,
      observer: Option[Observer[KIO]] = None,
  ): SurrealClient[KIO, KStream] < (Scope & Async & Abort[Throwable]) =
    connectResource(settings, authFetcher = None, observer = observer)

  def withAuthProvider(
      settings: ClientSettings,
      authProvider: KIO[Auth],
      observer: Option[Observer[KIO]] = None,
  ): SurrealClient[KIO, KStream] < (Scope & Async & Abort[Throwable]) =
    val timeout                                = Duration.fromScala(settings.connectTimeout)
    val fetcher: () => CompletableFuture[Auth] = () => CompletableFuture.supplyAsync(() => Sync.Unsafe.evalOrThrow(KyoApp.runAndBlock(timeout)(authProvider)))
    connectResource(settings, authFetcher = Some(fetcher), observer = observer)

  private def connectResource(
      settings: ClientSettings,
      authFetcher: Option[() => CompletableFuture[Auth]],
      observer: Option[Observer[KIO]],
  ): SurrealClient[KIO, KStream] < (Scope & Async & Abort[Throwable]) =
    observer match
      case None      =>
        Scope.acquireRelease(
          SurrealClient.connect[KIO, KStream](settings, None, authFetcher)
        )(_.close)
      case Some(obs) =>
        Scope
          .acquireRelease(
            Sync.defer {
              val exec = Executors.newSingleThreadExecutor { r =>
                val t = new Thread(r, "surreal4s-kyo-observer")
                t.setDaemon(true)
                t
              }
              val sink = makeEventSink(exec, obs)
              SurrealClient.connectWithEventSink[KIO, KStream](settings, Some(obs), authFetcher, sink).map(client => (client, exec))
            }
          ) { case (client, exec) =>
            client.close.map(_ => Sync.defer(exec.shutdown(): Unit))
          }
          .map(_._1)

  private def makeEventSink(exec: ExecutorService, observer: Observer[KIO]): ObserverEvent => Unit =
    val timeout = Duration.fromScala(5.seconds)
    ev =>
      try
        exec.execute(() => {
          try Sync.Unsafe.evalOrThrow(KyoApp.runAndBlock(timeout)(Abort.recover[Throwable](_ => (), _ => ())(observer.onEvent(ev))))
          catch case _: Throwable => ()
        })
      catch case _: Throwable => ()
