package surreal4s.runtime.rapid

import java.util.concurrent.{CompletableFuture, ExecutorService, Executors}

import rapid.Task

import surreal4s.{Auth, ClientSettings, Observer, ObserverEvent, SurrealClient}

import RapidInstances.given

object SurrealClientResource:

  def apply[A](
      settings: ClientSettings,
      observer: Option[Observer[Task]] = None,
  )(use: SurrealClient[Task, RapidStream] => Task[A]): Task[A] =
    withClient(settings, authFetcher = None, observer = observer)(use)

  def withAuthProvider[A](
      settings: ClientSettings,
      authProvider: Task[Auth],
      observer: Option[Observer[Task]] = None,
  )(use: SurrealClient[Task, RapidStream] => Task[A]): Task[A] =
    val fetcher: () => CompletableFuture[Auth] = () => CompletableFuture.supplyAsync(() => authProvider.sync())
    withClient(settings, authFetcher = Some(fetcher), observer = observer)(use)

  private def withClient[A](
      settings: ClientSettings,
      authFetcher: Option[() => CompletableFuture[Auth]],
      observer: Option[Observer[Task]],
  )(use: SurrealClient[Task, RapidStream] => Task[A]): Task[A] =
    observer match
      case None      =>
        SurrealClient
          .connect[Task, RapidStream](settings, None, authFetcher)
          .flatMap(client => Task.defer(use(client)).guarantee(client.close))
      case Some(obs) =>
        Task {
          Executors.newSingleThreadExecutor { r =>
            val t = new Thread(r, "surreal4s-rapid-observer")
            t.setDaemon(true)
            t
          }
        }.flatMap { exec =>
          val sink = makeEventSink(exec, obs)
          SurrealClient
            .connectWithEventSink[Task, RapidStream](settings, Some(obs), authFetcher, sink)
            .flatMap(client => Task.defer(use(client)).guarantee(client.close))
            .guarantee(Task(exec.shutdown(): Unit))
        }

  private def makeEventSink(exec: ExecutorService, observer: Observer[Task]): ObserverEvent => Unit =
    ev =>
      try
        exec.execute(() => {
          try observer.onEvent(ev).handleError(_ => Task.unit).sync()
          catch case _: Throwable => ()
        })
      catch case _: Throwable => ()
