package surreal4s.runtime.ox

import java.util.UUID

import scala.concurrent.duration.*

import ox.{sleep, supervised, timeoutOption}
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import surreal4s.{Streamable, SurrealValue}
import surreal4s.testkit.{RuntimeLaws, ScriptedTransport}

import OxInstances.given

final class OxRuntimeSpec extends AnyWordSpec, Matchers:
  private val runDirect: [A] => Direct[A] => A =
    [A] => (direct: Direct[A]) => supervised(direct)

  private val collectStream: [A] => (DirectFlow[A], Streamable[DirectFlow, A]) => Vector[A] =
    [A] => (flow: DirectFlow[A], _: Streamable[DirectFlow, A]) => supervised(flow.runToList().toVector)

  private val takeStream: [A] => (DirectFlow[A], Int, Streamable[DirectFlow, A]) => Vector[A] =
    [A] => (flow: DirectFlow[A], n: Int, _: Streamable[DirectFlow, A]) => supervised(flow.take(n).runToList().toVector)

  "surreal4s-ox runtime" should {
    "satisfy Effect laws" in {
      RuntimeLaws.verifyEffectLaws[Direct](runDirect)
    }

    "execute CRUD and typed graph traversals" in {
      RuntimeLaws.verifyCrudAndGraph[Direct, DirectFlow](runDirect, collectStream)
    }

    "decode raw statement results via Read.value" in {
      RuntimeLaws.verifyReadValue[Direct, DirectFlow](runDirect)
    }

    "stream pages lazily via TableRead.pagedStream" in {
      RuntimeLaws.verifyPagedStream[Direct, DirectFlow](collectStream)
    }

    "commit transactions on success" in {
      RuntimeLaws.verifyTransactionCommit[Direct, DirectFlow](runDirect)
    }

    "cancel transactions on body failure" in {
      RuntimeLaws.verifyTransactionRollbackOnError[Direct, DirectFlow](runDirect)
    }

    "cancel transactions when the scope is interrupted" in {
      val transport = ScriptedTransport()
      val client    = transport.client[Direct, DirectFlow]()
      transport.onMethod("begin")(_ => Right(SurrealValue.Uuid(UUID.randomUUID())))
      transport.onMethod("cancel")(_ => Right(SurrealValue.NoneVal))

      supervised(timeoutOption(200.millis)(client.transaction()(_ => sleep(1.hour)))) shouldBe None
      transport.recordedRequests.map(_.method) should contain("cancel")
    }

    "abort transactions on connection generation change" in {
      RuntimeLaws.verifyTransactionGenerationPinning[Direct, DirectFlow](runDirect)
    }

    "retry transactions on TransactionConflict when configured" in {
      RuntimeLaws.verifyTransactionOptInRetry[Direct, DirectFlow](runDirect)
    }

    "manage isolated sessions with attach and guaranteed detach" in {
      RuntimeLaws.verifySessions[Direct, DirectFlow](runDirect)
    }

    "stream provisional rows" in {
      RuntimeLaws.verifyProvisionalStreamRows[Direct, DirectFlow](collectStream)
    }

    "emit only the final statement in multi-statement provisionalStream" in {
      RuntimeLaws.verifyProvisionalStreamMultiStatement[Direct, DirectFlow](collectStream)
    }

    "raise StreamRetracted when a provisional stream fails after emitting rows" in {
      RuntimeLaws.verifyProvisionalStreamRetracted[Direct, DirectFlow](collectStream)
    }

    "send query_cancel on early provisionalStream termination" in {
      RuntimeLaws.verifyProvisionalStreamEarlyCancel[Direct, DirectFlow](takeStream)
    }

    "deliver buffered live notifications and terminate cleanly on KILLED" in {
      RuntimeLaws.verifyLivePreRegistrationAndKilled[Direct, DirectFlow](collectStream)
    }

    "fail live stream with LiveQueryFailed on ERROR action" in {
      RuntimeLaws.verifyLiveServerError[Direct, DirectFlow](collectStream)
    }

    "emit LiveEvent.DecodeFailed and continue streaming subsequent records" in {
      RuntimeLaws.verifyLiveDecodeFailedContinues[Direct, DirectFlow](collectStream)
    }

    "send kill RPC on early live stream termination" in {
      RuntimeLaws.verifyLiveEarlyStopSendsKill[Direct, DirectFlow](takeStream)
    }
  }
