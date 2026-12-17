package surreal4s.runtime.kyo

import java.util.concurrent.atomic.AtomicReference

import kyo.*

import surreal4s.{ExitCase, StreamBridge, Streamable}

trait KyoBridgeInstance:

  given kyoStreamable: [A] => (emitTag: Tag[Emit[Chunk[A]]]) => Streamable[KStream, A] =
    KyoBridgeInstance.KyoStreamable(emitTag)

  given kyoBridge: StreamBridge[KIO, KStream] = new StreamBridge[KIO, KStream]:
    private def tagOf[A](evidence: Streamable[KStream, A]): Tag[Emit[Chunk[A]]] =
      evidence match
        case derived: KyoBridgeInstance.KyoStreamable[A @unchecked] => derived.emitTag
        case _                                                      =>
          throw UnsupportedOperationException(
            "surreal4s-kyo streams require the Streamable derived by KyoInstances, which carries the kyo Tag of the element type."
          )

    def unfoldChunks[R, A](
        acquire: KIO[R]
    )(
        release: (R, ExitCase) => KIO[Unit]
    )(
        pull: R => KIO[Option[Vector[A]]]
    )(using evidence: Streamable[KStream, A]): KStream[A] =
      given Tag[Emit[Chunk[A]]] = tagOf(evidence)

      val opened = Sync.defer {
        val ended = AtomicReference[ExitCase](ExitCase.Succeeded)
        Scope.acquireRelease(acquire)(r => release(r, ended.get)).map { resource =>
          Stream[A, Async & Abort[Throwable]] {
            Loop.foreach {
              Abort.run[Throwable](pull(resource)).map { res =>
                res.foldError(
                  {
                    case Some(chunk) => Emit.valueWith(Chunk.from(chunk))(Loop.continue)
                    case None        => Loop.done
                  },
                  _ => {
                    ended.set(KyoEffectInstance.exitCaseOf(res))
                    Abort.get(res).map(_ => Loop.done)
                  },
                )
              }
            }
          }
        }
      }

      Stream.unwrap(opened).handle(Scope.run)
    end unfoldChunks

    def fromVector[A](values: KIO[Vector[A]])(using evidence: Streamable[KStream, A]): KStream[A] =
      given Tag[Emit[Chunk[A]]] = tagOf(evidence)
      Stream[A, Async & Abort[Throwable]] {
        values.map(v => Emit.value(Chunk.from(v)))
      }

object KyoBridgeInstance extends KyoBridgeInstance:
  private[kyo] final case class KyoStreamable[A](emitTag: Tag[Emit[Chunk[A]]]) extends Streamable[KStream, A]
