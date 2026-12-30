package surreal4s

export bridge4s.ExitCase

type Effect[F[*]]             = bridge4s.AsyncEffect[F]
type Streamable[S[*], A]      = bridge4s.streams.Streamable[S, A]
type StreamBridge[F[*], S[*]] = bridge4s.streams.StreamBridge[F, S]

object Effect:
  inline def apply[F[*]](using F: Effect[F]): F.type = F

object StreamBridge:
  inline def apply[F[*], S[*]](using B: StreamBridge[F, S]): B.type = B

  private[surreal4s] def fromVector[F[*], S[*], A](values: F[Vector[A]])(using F: Effect[F], S: StreamBridge[F, S], A: Streamable[S, A]): S[A] =
    S.unfoldChunks(F.delay(java.util.concurrent.atomic.AtomicBoolean(false)))((_, _) => F.unit) { taken =>
      F.suspend {
        if taken.getAndSet(true)
        then F.pure(None)
        else F.map(values)(Some(_))
      }
    }
