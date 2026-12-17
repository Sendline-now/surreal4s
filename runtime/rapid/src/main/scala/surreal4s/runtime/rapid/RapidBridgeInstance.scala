package surreal4s.runtime.rapid

import java.util.concurrent.atomic.AtomicReference

import scala.util.{Failure, Success}

import rapid.{Pull, Step, Stream, Task}

import surreal4s.{ExitCase, StreamBridge, Streamable}

trait RapidBridgeInstance:

  given rapidStreamable: [A] => Streamable[RapidStream, A] = Streamable.marker[RapidStream, A]

  given rapidBridge: StreamBridge[Task, RapidStream] = new StreamBridge[Task, RapidStream]:
    def unfoldChunks[R, A](
        acquire: Task[R]
    )(
        release: (R, ExitCase) => Task[Unit]
    )(
        pull: R => Task[Option[Vector[A]]]
    )(using Streamable[RapidStream, A]): Stream[A] =
      Stream(acquire.map { resource =>
        val unread = AtomicReference(List.empty[A])
        val ended  = AtomicReference[ExitCase](ExitCase.Succeeded)

        def emitting(elements: List[A]): Step[A] =
          elements match
            case Nil          => Step.Skip
            case head :: tail =>
              unread.set(tail)
              Step.Emit(head)

        val step = Task.defer {
          val cur = unread.get
          if cur.nonEmpty then Task.pure(emitting(cur))
          else
            pull(resource).attempt.flatMap {
              case Success(Some(chunk)) => Task.pure(emitting(chunk.toList))
              case Success(None)        => Task.pure(Step.Stop)
              case Failure(err)         =>
                ended.set(ExitCase.Errored(err))
                Task.error(err)
            }
        }

        Pull(step, release(resource, ended.get))
      })
    end unfoldChunks

    def fromVector[A](values: Task[Vector[A]])(using Streamable[RapidStream, A]): Stream[A] =
      Stream(values.map { vec =>
        val unread = AtomicReference(vec.toList)
        val step   = Task {
          unread.get match
            case Nil          => Step.Stop
            case head :: tail =>
              unread.set(tail)
              Step.Emit(head)
        }
        Pull(step)
      })

object RapidBridgeInstance extends RapidBridgeInstance
