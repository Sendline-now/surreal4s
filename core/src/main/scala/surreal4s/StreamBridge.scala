package surreal4s

@annotation.implicitNotFound(
  "No Streamable[${S}, ${A}]. A runtime module supplies it: import surreal4s.cats.CatsInstances.given, surreal4s.zio.ZioInstances.given, " +
    "surreal4s.kyo.KyoInstances.given or surreal4s.rapid.RapidInstances.given"
)
trait Streamable[S[*], A]

object Streamable:
  private type AnyStream[A] = Any
  private val cached: Streamable[AnyStream, Any] = new Streamable[AnyStream, Any] {}

  private[surreal4s] def marker[S[*], A]: Streamable[S, A] =
    cached.asInstanceOf[Streamable[S, A]]

@annotation.implicitNotFound(
  "No StreamBridge[${F}, ${S}]. A runtime module supplies it: import surreal4s.cats.CatsInstances.given, surreal4s.zio.ZioInstances.given, " +
    "surreal4s.kyo.KyoInstances.given or surreal4s.rapid.RapidInstances.given"
)
trait StreamBridge[F[*], S[*]]:
  def unfoldChunks[R, A](
      acquire: F[R]
  )(
      release: (R, ExitCase) => F[Unit]
  )(
      pull: R => F[Option[Vector[A]]]
  )(using Streamable[S, A]): S[A]

  def fromVector[A](values: F[Vector[A]])(using Streamable[S, A]): S[A]

object StreamBridge:
  inline def apply[F[*], S[*]](using B: StreamBridge[F, S]): B.type = B
