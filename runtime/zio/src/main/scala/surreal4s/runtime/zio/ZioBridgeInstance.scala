package surreal4s.runtime.zio

import zio.stream.ZStream
import zio.{Chunk, Task, ZIO}

import surreal4s.{ExitCase, StreamBridge, Streamable}

trait ZioBridgeInstance:

  given zioStreamable: [A] => Streamable[ZioStream, A] = Streamable.marker[ZioStream, A]

  given zioBridge: StreamBridge[Task, ZioStream] = new StreamBridge[Task, ZioStream]:
    def unfoldChunks[R, A](
        acquire: Task[R]
    )(
        release: (R, ExitCase) => Task[Unit]
    )(
        pull: R => Task[Option[Vector[A]]]
    )(using Streamable[ZioStream, A]): ZStream[Any, Throwable, A] =
      ZStream
        .acquireReleaseExitWith(acquire)((r, exit) => release(r, ZioEffectInstance.exitCaseOf(exit.asInstanceOf[zio.Exit[Throwable, Any]])).orDie)
        .flatMap { resource =>
          ZStream.repeatZIOChunkOption {
            pull(resource).mapError(Some(_)).flatMap {
              case Some(chunk) => ZIO.succeed(Chunk.fromIterable(chunk))
              case None        => ZIO.fail(None)
            }
          }
        }

    def fromVector[A](values: Task[Vector[A]])(using Streamable[ZioStream, A]): ZStream[Any, Throwable, A] =
      ZStream.fromIterableZIO(values)

object ZioBridgeInstance extends ZioBridgeInstance
