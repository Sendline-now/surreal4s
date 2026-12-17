package surreal4s.runtime.rapid

import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.{CompletableFuture, ExecutionException, TimeUnit}

import scala.util.{Failure, Success, Try}
import scala.concurrent.duration.FiniteDuration

import rapid.Task

import surreal4s.{Effect, ExitCase}

trait RapidEffectInstance:

  given rapidEffect: Effect[Task] = new Effect[Task]:
    def pure[A](a: A): Task[A]                                            = Task.pure(a)
    def delay[A](a: => A): Task[A]                                        = Task(a)
    def map[A, B](fa: Task[A])(f: A => B): Task[B]                        = fa.map(f)
    def flatMap[A, B](fa: Task[A])(f: A => Task[B]): Task[B]              = fa.flatMap(f)
    def raiseError[A](error: Throwable): Task[A]                          = Task.error(error)
    def handleErrorWith[A](fa: Task[A])(f: Throwable => Task[A]): Task[A] = fa.handleError(f)

    override def suspend[A](fa: => Task[A]): Task[A] = Task.defer(fa)

    def sleep(duration: FiniteDuration): Task[Unit] = Task.sleep(duration)

    def monotonic: Task[FiniteDuration] =
      Task(FiniteDuration(System.nanoTime(), TimeUnit.NANOSECONDS))

    def race[A, B](fa: Task[A], fb: Task[B]): Task[Either[A, B]] =
      fa.start.flatMap { one =>
        fb.start.flatMap { other =>
          val settled = Task.completable[Either[A, B]]
          val done    = AtomicBoolean(false)

          def settle(outcome: Try[Either[A, B]]): Unit =
            settled.complete(outcome): Unit
            done.set(true)

          def waiting(pause: FiniteDuration): Task[Either[A, B]] =
            Task.defer {
              if RapidEffectInstance.waitsOnThreads || done.get
              then settled
              else Task.sleep(pause).flatMap(_ => waiting((pause * 2).min(RapidEffectInstance.LongestPause)))
            }

          one.onComplete(outcome => settle(outcome.map(Left(_))))
          other.onComplete(outcome => settle(outcome.map(Right(_))))

          waiting(RapidEffectInstance.ShortestPause).attempt.flatMap(outcome => one.cancel.flatMap(_ => other.cancel).map(_ => outcome.get))
        }
      }

    def fromFuture[A](future: => CompletableFuture[A]): Task[A] =
      Task {
        val started = future
        try started.get()
        catch
          case interrupted: InterruptedException =>
            started.cancel(true): Unit
            throw interrupted
          case failed: ExecutionException        =>
            throw Option(failed.getCause).getOrElse(failed)
      }

    def guaranteeCase[A](fa: Task[A])(finalizer: ExitCase => Task[Unit]): Task[A] =
      fa.attempt.flatMap { outcome =>
        val exitCase = outcome match
          case Success(_)     => ExitCase.Succeeded
          case Failure(error) => ExitCase.Errored(error)

        runFinalizer(exitCase, finalizer).map(_ => outcome.get)
      }

object RapidEffectInstance extends RapidEffectInstance:
  private val VirtualThreadsSince: Int      = 21
  private val ShortestPause: FiniteDuration = FiniteDuration(1, TimeUnit.MILLISECONDS)
  private val LongestPause: FiniteDuration  = FiniteDuration(50, TimeUnit.MILLISECONDS)

  private val waitsOnThreads: Boolean = Runtime.version.feature >= VirtualThreadsSince
