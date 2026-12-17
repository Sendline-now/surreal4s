package surreal4s.runtime.cats

import java.util.concurrent.CompletableFuture

import scala.concurrent.duration.FiniteDuration

import cats.effect.kernel.{Async, Outcome}

import surreal4s.{Effect, ExitCase}

trait CatsEffectInstance:
  given catsEffect: [F[*]] => (F: Async[F]) => Effect[F] = new Effect[F]:
    def pure[A](a: A): F[A]                                      = F.pure(a)
    def delay[A](a: => A): F[A]                                  = F.delay(a)
    def map[A, B](fa: F[A])(f: A => B): F[B]                     = F.map(fa)(f)
    def flatMap[A, B](fa: F[A])(f: A => F[B]): F[B]              = F.flatMap(fa)(f)
    def raiseError[A](error: Throwable): F[A]                    = F.raiseError(error)
    def handleErrorWith[A](fa: F[A])(f: Throwable => F[A]): F[A] = F.handleErrorWith(fa)(f)

    override def suspend[A](fa: => F[A]): F[A]                 = F.defer(fa)
    override def attempt[A](fa: F[A]): F[Either[Throwable, A]] = F.attempt(fa)

    def sleep(duration: FiniteDuration): F[Unit]             = F.sleep(duration)
    def monotonic: F[FiniteDuration]                         = F.monotonic
    def race[A, B](fa: F[A], fb: F[B]): F[Either[A, B]]      = F.race(fa, fb)
    def fromFuture[A](future: => CompletableFuture[A]): F[A] = F.fromCompletableFuture(F.delay(future))

    def guaranteeCase[A](fa: F[A])(finalizer: ExitCase => F[Unit]): F[A] =
      F.guaranteeCase(fa)(outcome => F.defer(runFinalizer(CatsEffectInstance.exitCaseOf(outcome), finalizer)))

    override def bracketCase[A, B](acquire: F[A])(use: A => F[B])(release: (A, ExitCase) => F[Unit]): F[B] =
      F.bracketCase(acquire)(use) { (a, outcome) =>
        F.defer(
          runFinalizer(
            CatsEffectInstance.exitCaseOf(outcome),
            exitCase => release(a, exitCase),
          )
        )
      }

object CatsEffectInstance extends CatsEffectInstance:
  private[cats] def exitCaseOf[F[*], A](outcome: Outcome[F, Throwable, A]): ExitCase =
    outcome match
      case Outcome.Succeeded(_) => ExitCase.Succeeded
      case Outcome.Errored(err) => ExitCase.Errored(err)
      case Outcome.Canceled()   => ExitCase.Canceled
