package surreal4s.runtime.rapid

import rapid.Task
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import surreal4s.Streamable
import surreal4s.testkit.RuntimeLaws

import RapidInstances.given

final class RapidRuntimeSpec extends AnyWordSpec, Matchers:
  private val runTask: [A] => Task[A] => A =
    [A] => (task: Task[A]) => task.sync()

  private val collectStream: [A] => (RapidStream[A], Streamable[RapidStream, A]) => Vector[A] =
    [A] => (s: RapidStream[A], _: Streamable[RapidStream, A]) => s.toVector.sync()

  private val takeStream: [A] => (RapidStream[A], Int, Streamable[RapidStream, A]) => Vector[A] =
    [A] => (s: RapidStream[A], n: Int, _: Streamable[RapidStream, A]) => s.take(n).toVector.sync()

  "surreal4s-rapid runtime" should {
    "satisfy Effect laws" in {
      RuntimeLaws.verifyEffectLaws[Task](runTask)
    }

    "execute CRUD and typed graph traversals" in {
      RuntimeLaws.verifyCrudAndGraph[Task, RapidStream](runTask, collectStream)
    }

    "decode raw statement results via Read.value" in {
      RuntimeLaws.verifyReadValue[Task, RapidStream](runTask)
    }

    "stream pages lazily via TableRead.pagedStream" in {
      RuntimeLaws.verifyPagedStream[Task, RapidStream](collectStream)
    }

    "commit transactions on success" in {
      RuntimeLaws.verifyTransactionCommit[Task, RapidStream](runTask)
    }

    "cancel transactions on body failure" in {
      RuntimeLaws.verifyTransactionRollbackOnError[Task, RapidStream](runTask)
    }

    "abort transactions on connection generation change" in {
      RuntimeLaws.verifyTransactionGenerationPinning[Task, RapidStream](runTask)
    }

    "retry transactions on TransactionConflict when configured" in {
      RuntimeLaws.verifyTransactionOptInRetry[Task, RapidStream](runTask)
    }

    "manage isolated sessions with attach and guaranteed detach" in {
      RuntimeLaws.verifySessions[Task, RapidStream](runTask)
    }

    "stream provisional rows" in {
      RuntimeLaws.verifyProvisionalStreamRows[Task, RapidStream](collectStream)
    }

    "emit only the final statement in multi-statement provisionalStream" in {
      RuntimeLaws.verifyProvisionalStreamMultiStatement[Task, RapidStream](collectStream)
    }

    "raise StreamRetracted when a provisional stream fails after emitting rows" in {
      RuntimeLaws.verifyProvisionalStreamRetracted[Task, RapidStream](collectStream)
    }

    "send query_cancel on early provisionalStream termination" in {
      RuntimeLaws.verifyProvisionalStreamEarlyCancel[Task, RapidStream](takeStream, takeNeedsExtraElement = true)
    }

    "deliver buffered live notifications and terminate cleanly on KILLED" in {
      RuntimeLaws.verifyLivePreRegistrationAndKilled[Task, RapidStream](collectStream)
    }

    "fail live stream with LiveQueryFailed on ERROR action" in {
      RuntimeLaws.verifyLiveServerError[Task, RapidStream](collectStream)
    }

    "emit LiveEvent.DecodeFailed and continue streaming subsequent records" in {
      RuntimeLaws.verifyLiveDecodeFailedContinues[Task, RapidStream](collectStream)
    }

    "send kill RPC on early live stream termination" in {
      RuntimeLaws.verifyLiveEarlyStopSendsKill[Task, RapidStream](takeStream, takeNeedsExtraElement = true)
    }
  }
