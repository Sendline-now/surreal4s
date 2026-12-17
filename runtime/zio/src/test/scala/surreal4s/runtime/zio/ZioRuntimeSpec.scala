package surreal4s.runtime.zio

import zio.{Runtime, Task, Unsafe}
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import surreal4s.Streamable
import surreal4s.testkit.RuntimeLaws

import ZioInstances.given

final class ZioRuntimeSpec extends AnyWordSpec, Matchers:
  private val runTask: [A] => Task[A] => A =
    [A] => (task: Task[A]) => Unsafe.unsafe { unsafe ?=> Runtime.default.unsafe.run(task).getOrThrow() }

  private val collectStream: [A] => (ZioStream[A], Streamable[ZioStream, A]) => Vector[A] =
    [A] => (s: ZioStream[A], _: Streamable[ZioStream, A]) => runTask(s.runCollect.map(_.toVector))

  private val takeStream: [A] => (ZioStream[A], Int, Streamable[ZioStream, A]) => Vector[A] =
    [A] => (s: ZioStream[A], n: Int, _: Streamable[ZioStream, A]) => runTask(s.take(n.toLong).runCollect.map(_.toVector))

  "surreal4s-zio runtime" should {
    "satisfy Effect laws" in {
      RuntimeLaws.verifyEffectLaws[Task](runTask)
    }

    "execute CRUD and typed graph traversals" in {
      RuntimeLaws.verifyCrudAndGraph[Task, ZioStream](runTask, collectStream)
    }

    "decode raw statement results via Read.value" in {
      RuntimeLaws.verifyReadValue[Task, ZioStream](runTask)
    }

    "stream pages lazily via TableRead.pagedStream" in {
      RuntimeLaws.verifyPagedStream[Task, ZioStream](collectStream)
    }

    "commit transactions on success" in {
      RuntimeLaws.verifyTransactionCommit[Task, ZioStream](runTask)
    }

    "cancel transactions on body failure" in {
      RuntimeLaws.verifyTransactionRollbackOnError[Task, ZioStream](runTask)
    }

    "abort transactions on connection generation change" in {
      RuntimeLaws.verifyTransactionGenerationPinning[Task, ZioStream](runTask)
    }

    "retry transactions on TransactionConflict when configured" in {
      RuntimeLaws.verifyTransactionOptInRetry[Task, ZioStream](runTask)
    }

    "manage isolated sessions with attach and guaranteed detach" in {
      RuntimeLaws.verifySessions[Task, ZioStream](runTask)
    }

    "stream provisional rows" in {
      RuntimeLaws.verifyProvisionalStreamRows[Task, ZioStream](collectStream)
    }

    "emit only the final statement in multi-statement provisionalStream" in {
      RuntimeLaws.verifyProvisionalStreamMultiStatement[Task, ZioStream](collectStream)
    }

    "raise StreamRetracted when a provisional stream fails after emitting rows" in {
      RuntimeLaws.verifyProvisionalStreamRetracted[Task, ZioStream](collectStream)
    }

    "send query_cancel on early provisionalStream termination" in {
      RuntimeLaws.verifyProvisionalStreamEarlyCancel[Task, ZioStream](takeStream)
    }

    "deliver buffered live notifications and terminate cleanly on KILLED" in {
      RuntimeLaws.verifyLivePreRegistrationAndKilled[Task, ZioStream](collectStream)
    }

    "fail live stream with LiveQueryFailed on ERROR action" in {
      RuntimeLaws.verifyLiveServerError[Task, ZioStream](collectStream)
    }

    "emit LiveEvent.DecodeFailed and continue streaming subsequent records" in {
      RuntimeLaws.verifyLiveDecodeFailedContinues[Task, ZioStream](collectStream)
    }

    "send kill RPC on early live stream termination" in {
      RuntimeLaws.verifyLiveEarlyStopSendsKill[Task, ZioStream](takeStream)
    }
  }
