package surreal4s.runtime.kyo

import scala.concurrent.duration.*

import kyo.*
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import surreal4s.{LiveEvent, Streamable}
import surreal4s.testkit.RuntimeLaws

import KyoInstances.given

final class KyoRuntimeSpec extends AnyWordSpec, Matchers:
  private given AllowUnsafe = AllowUnsafe.embrace.danger

  private val runKio: [A] => KIO[A] => A =
    [A] => (io: KIO[A]) => Sync.Unsafe.evalOrThrow(KyoApp.runAndBlock(kyo.Duration.fromScala(10.seconds))(io))

  private val collectStream: [A] => (KStream[A], Streamable[KStream, A]) => Vector[A] =
    [A] =>
      (s: KStream[A], ev: Streamable[KStream, A]) =>
        given Streamable[KStream, A] = ev
        runKio(kyoBridge.foldChunks(s, 1, Vector.empty[A])((done, chunk) => done ++ chunk))

  private def takeStreamOf[E](using tag: Tag[Emit[Chunk[E]]]): [A] => (KStream[A], Int, Streamable[KStream, A]) => Vector[A] =
    [A] =>
      (s: KStream[A], n: Int, _: Streamable[KStream, A]) =>
        given Tag[Emit[Chunk[A]]] = tag.asInstanceOf[Tag[Emit[Chunk[A]]]]
        runKio(s.take(n).run.map(_.toVector))

  "surreal4s-kyo runtime" should {
    "satisfy Effect laws" in {
      RuntimeLaws.verifyEffectLaws[KIO](runKio)
    }

    "execute CRUD and typed graph traversals" in {
      RuntimeLaws.verifyCrudAndGraph[KIO, KStream](runKio, collectStream)
    }

    "decode raw statement results via Read.value" in {
      RuntimeLaws.verifyReadValue[KIO, KStream](runKio)
    }

    "stream pages lazily via TableRead.pagedStream" in {
      RuntimeLaws.verifyPagedStream[KIO, KStream](collectStream)
    }

    "commit transactions on success" in {
      RuntimeLaws.verifyTransactionCommit[KIO, KStream](runKio)
    }

    "cancel transactions on body failure" in {
      RuntimeLaws.verifyTransactionRollbackOnError[KIO, KStream](runKio)
    }

    "abort transactions on connection generation change" in {
      RuntimeLaws.verifyTransactionGenerationPinning[KIO, KStream](runKio)
    }

    "retry transactions on TransactionConflict when configured" in {
      RuntimeLaws.verifyTransactionOptInRetry[KIO, KStream](runKio)
    }

    "manage isolated sessions with attach and guaranteed detach" in {
      RuntimeLaws.verifySessions[KIO, KStream](runKio)
    }

    "stream provisional rows" in {
      RuntimeLaws.verifyProvisionalStreamRows[KIO, KStream](collectStream)
    }

    "emit only the final statement in multi-statement provisionalStream" in {
      RuntimeLaws.verifyProvisionalStreamMultiStatement[KIO, KStream](collectStream)
    }

    "raise StreamRetracted when a provisional stream fails after emitting rows" in {
      RuntimeLaws.verifyProvisionalStreamRetracted[KIO, KStream](collectStream)
    }

    "send query_cancel on early provisionalStream termination" in {
      RuntimeLaws.verifyProvisionalStreamEarlyCancel[KIO, KStream](takeStreamOf[RuntimeLaws.Rider])
    }

    "deliver buffered live notifications and terminate cleanly on KILLED" in {
      RuntimeLaws.verifyLivePreRegistrationAndKilled[KIO, KStream](collectStream)
    }

    "fail live stream with LiveQueryFailed on ERROR action" in {
      RuntimeLaws.verifyLiveServerError[KIO, KStream](collectStream)
    }

    "emit LiveEvent.DecodeFailed and continue streaming subsequent records" in {
      RuntimeLaws.verifyLiveDecodeFailedContinues[KIO, KStream](collectStream)
    }

    "send kill RPC on early live stream termination" in {
      RuntimeLaws.verifyLiveEarlyStopSendsKill[KIO, KStream](takeStreamOf[LiveEvent[RuntimeLaws.Machine]])
    }
  }
