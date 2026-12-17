package surreal4s

import java.util.concurrent.CompletableFuture

import scala.concurrent.duration.FiniteDuration

enum ExitCase:
  case Succeeded
  case Errored(error: Throwable)
  case Canceled

@annotation.implicitNotFound(
  "No Effect[${F}]. A runtime module supplies it: import surreal4s.runtime.cats.CatsInstances.given, surreal4s.runtime.zio.ZioInstances.given, " +
    "surreal4s.runtime.kyo.KyoInstances.given or surreal4s.runtime.rapid.RapidInstances.given"
)
trait Effect[F[*]]:
  def pure[A](a: A): F[A]
  def delay[A](a: => A): F[A]
  def map[A, B](fa: F[A])(f: A => B): F[B]
  def flatMap[A, B](fa: F[A])(f: A => F[B]): F[B]
  def raiseError[A](error: Throwable): F[A]
  def handleErrorWith[A](fa: F[A])(f: Throwable => F[A]): F[A]
  def guaranteeCase[A](fa: F[A])(finalizer: ExitCase => F[Unit]): F[A]
  def sleep(duration: FiniteDuration): F[Unit]
  def monotonic: F[FiniteDuration]
  def race[A, B](fa: F[A], fb: F[B]): F[Either[A, B]]
  def fromFuture[A](future: => CompletableFuture[A]): F[A]

  def bracketCase[A, B](acquire: F[A])(use: A => F[B])(release: (A, ExitCase) => F[Unit]): F[B] =
    flatMap(acquire)(a => guaranteeCase(use(a))(exit => release(a, exit)))

  protected final def runFinalizer(exitCase: ExitCase, finalizer: ExitCase => F[Unit]): F[Unit] =
    handleErrorWith(finalizer(exitCase)) { finalizerError =>
      exitCase match
        case ExitCase.Succeeded         => raiseError(finalizerError)
        case ExitCase.Canceled          => unit
        case ExitCase.Errored(original) =>
          if original ne finalizerError
          then delay(original.addSuppressed(finalizerError))
          else unit
    }

  def suspend[A](fa: => F[A]): F[A] = flatMap(delay(()))(_ => fa)
  def unit: F[Unit]                 = pure(())
  def void[A](fa: F[A]): F[Unit]    = map(fa)(_ => ())

  def attempt[A](fa: F[A]): F[Either[Throwable, A]] =
    handleErrorWith(
      map(fa) { a =>
        Right(a): Either[Throwable, A]
      }
    )(error => pure(Left(error)))

object Effect:
  inline def apply[F[*]](using F: Effect[F]): F.type = F
