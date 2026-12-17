package surreal4s.runtime.cats

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import surreal4s.Streamable
import surreal4s.testkit.RuntimeLaws

import CatsInstances.given

final class CatsRuntimeSpec extends AnyWordSpec, Matchers:
  private val runIO: [A] => IO[A] => A =
    [A] => (io: IO[A]) => io.unsafeRunSync()

  private val collectStream: [A] => (CatsStream[IO][A], Streamable[CatsStream[IO], A]) => Vector[A] =
    [A] => (s: fs2.Stream[IO, A], _: Streamable[CatsStream[IO], A]) => s.compile.toVector.unsafeRunSync()

  private val takeStream: [A] => (CatsStream[IO][A], Int, Streamable[CatsStream[IO], A]) => Vector[A] =
    [A] => (s: fs2.Stream[IO, A], n: Int, _: Streamable[CatsStream[IO], A]) => s.take(n.toLong).compile.toVector.unsafeRunSync()

  "surreal4s-cats runtime" should {
    "satisfy Effect laws" in {
      RuntimeLaws.verifyEffectLaws[IO](runIO)
    }

    "execute CRUD and typed graph traversals" in {
      RuntimeLaws.verifyCrudAndGraph[IO, CatsStream[IO]](runIO, collectStream)
    }

    "decode raw statement results via Read.value" in {
      RuntimeLaws.verifyReadValue[IO, CatsStream[IO]](runIO)
    }

    "stream pages lazily via TableRead.pagedStream" in {
      RuntimeLaws.verifyPagedStream[IO, CatsStream[IO]](collectStream)
    }

    "commit transactions on success" in {
      RuntimeLaws.verifyTransactionCommit[IO, CatsStream[IO]](runIO)
    }

    "cancel transactions on body failure" in {
      RuntimeLaws.verifyTransactionRollbackOnError[IO, CatsStream[IO]](runIO)
    }

    "abort transactions on connection generation change" in {
      RuntimeLaws.verifyTransactionGenerationPinning[IO, CatsStream[IO]](runIO)
    }

    "retry transactions on TransactionConflict when configured" in {
      RuntimeLaws.verifyTransactionOptInRetry[IO, CatsStream[IO]](runIO)
    }

    "manage isolated sessions with attach and guaranteed detach" in {
      RuntimeLaws.verifySessions[IO, CatsStream[IO]](runIO)
    }

    "stream provisional rows" in {
      RuntimeLaws.verifyProvisionalStreamRows[IO, CatsStream[IO]](collectStream)
    }

    "emit only the final statement in multi-statement provisionalStream" in {
      RuntimeLaws.verifyProvisionalStreamMultiStatement[IO, CatsStream[IO]](collectStream)
    }

    "raise StreamRetracted when a provisional stream fails after emitting rows" in {
      RuntimeLaws.verifyProvisionalStreamRetracted[IO, CatsStream[IO]](collectStream)
    }

    "send query_cancel on early provisionalStream termination" in {
      RuntimeLaws.verifyProvisionalStreamEarlyCancel[IO, CatsStream[IO]](takeStream)
    }

    "deliver buffered live notifications and terminate cleanly on KILLED" in {
      RuntimeLaws.verifyLivePreRegistrationAndKilled[IO, CatsStream[IO]](collectStream)
    }

    "fail live stream with LiveQueryFailed on ERROR action" in {
      RuntimeLaws.verifyLiveServerError[IO, CatsStream[IO]](collectStream)
    }

    "emit LiveEvent.DecodeFailed and continue streaming subsequent records" in {
      RuntimeLaws.verifyLiveDecodeFailedContinues[IO, CatsStream[IO]](collectStream)
    }

    "send kill RPC on early live stream termination" in {
      RuntimeLaws.verifyLiveEarlyStopSendsKill[IO, CatsStream[IO]](takeStream)
    }
  }
