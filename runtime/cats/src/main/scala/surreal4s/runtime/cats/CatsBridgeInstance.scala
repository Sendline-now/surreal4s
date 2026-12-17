package surreal4s.runtime.cats

import scala.annotation.unused

import fs2.Stream
import cats.effect.kernel.{Async, Resource}

import surreal4s.{ExitCase, StreamBridge, Streamable}

trait CatsBridgeInstance:

  given catsStreamable: [F[*], A] => Streamable[CatsStream[F], A] = Streamable.marker[CatsStream[F], A]

  given catsBridge: [F[*]] => (@unused F: Async[F]) => StreamBridge[F, CatsStream[F]] = new StreamBridge[F, CatsStream[F]]:
    def unfoldChunks[R, A](
        acquire: F[R]
    )(
        release: (R, ExitCase) => F[Unit]
    )(
        pull: R => F[Option[Vector[A]]]
    )(using Streamable[CatsStream[F], A]): Stream[F, A] =
      Stream
        .bracketCase(acquire) { (r, exitCase) =>
          val mapped = exitCase match
            case Resource.ExitCase.Succeeded  => ExitCase.Succeeded
            case Resource.ExitCase.Errored(e) => ExitCase.Errored(e)
            case Resource.ExitCase.Canceled   => ExitCase.Canceled
          release(r, mapped)
        }
        .flatMap(r => Stream.repeatEval(pull(r)).unNoneTerminate.flatMap(Stream.emits))

    def fromVector[A](values: F[Vector[A]])(using Streamable[CatsStream[F], A]): Stream[F, A] =
      Stream.eval(values).flatMap(Stream.emits)

object CatsBridgeInstance extends CatsBridgeInstance
