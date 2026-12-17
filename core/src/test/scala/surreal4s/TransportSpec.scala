package surreal4s

import java.nio.ByteBuffer
import java.net.http.WebSocket
import java.util.UUID
import java.util.concurrent.{CompletableFuture, CopyOnWriteArrayList, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}

import scala.concurrent.duration.*

import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import surreal4s.codec.{CborCodec, CborReader, CborWriter, FieldPath}
import surreal4s.internal.*

final class TransportSpec extends AnyWordSpec, Matchers:
  import TransportSpec.*

  "WebSocketTransport" should {
    "handle 20,000 concurrent writes with synchronous sendBinary without StackOverflowError" in {
      val fakeWs    = new FakeWebSocket(onRequest = { (reqId, method, _, reply) =>
        method match
          case "version" => reply(encodeRpcOk(reqId, SurrealValue.Str("surrealdb-4.0.2")))
          case "ping"    => reply(encodeRpcOk(reqId, SurrealValue.Int64(reqId)))
          case _         => reply(encodeRpcOk(reqId, SurrealValue.NoneVal))
      })
      val settings  = ClientSettings.of("ws://localhost:8000/ns/t/db/t/rpc").withPingInterval(Duration.Zero)
      val transport = WebSocketTransport.connectWithOpener(settings, listener => fakeWs.attach(listener)).get(5, TimeUnit.SECONDS)
      try
        val total   = 20000
        val futures = Array.tabulate(total)(_ => transport.sendRpc(RpcRequest("ping"), 10.seconds))
        CompletableFuture.allOf(futures*).get(15, TimeUnit.SECONDS)
        futures.length shouldBe total
      finally transport.close().get(5, TimeUnit.SECONDS)
    }

    "reject outbound requests exceeding maxMessageBytes as NotSent without disrupting neighboring requests" in {
      val fakeWs    = new FakeWebSocket(onRequest = { (reqId, method, _, reply) =>
        method match
          case "version" => reply(encodeRpcOk(reqId, SurrealValue.Str("surrealdb-4.0.2")))
          case "ping"    => reply(encodeRpcOk(reqId, SurrealValue.Str("pong")))
          case _         => reply(encodeRpcOk(reqId, SurrealValue.NoneVal))
      })
      val settings  = ClientSettings.of("ws://localhost:8000/ns/t/db/t/rpc").withMaxMessageBytes(1024).withPingInterval(Duration.Zero)
      val transport = WebSocketTransport.connectWithOpener(settings, listener => fakeWs.attach(listener)).get(5, TimeUnit.SECONDS)
      try
        val hugePayload = "x" * 4096
        val failed      = intercept[Exception] {
          transport.sendRpc(RpcRequest("query", Vector(RpcParam.value(SurrealValue.Str(hugePayload)))), 5.seconds).get(5, TimeUnit.SECONDS)
        }
        unwrapCause(failed) shouldBe a[SurrealError.NotSent]

        val slice  = transport.sendRpc(RpcRequest("ping"), 5.seconds).get(5, TimeUnit.SECONDS)
        val reader = new CborReader(slice.bytes, slice.end, true)
        reader.seek(slice.start)
        reader.readString(FieldPath.Root) shouldBe Right("pong")
      finally transport.close().get(5, TimeUnit.SECONDS)
    }

    "return RequestTimedOut for in-flight timeouts and NotSent while removing expired items from writeQueue" in {
      val blockSend = new AtomicBoolean(false)
      val blocker   = new CompletableFuture[WebSocket]()
      val fakeWs    = new FakeWebSocket(
        onRequest = { (reqId, method, _, reply) =>
          method match
            case "version" => reply(encodeRpcOk(reqId, SurrealValue.Str("surrealdb-4.0.2")))
            case "slow"    => ()
            case _         => reply(encodeRpcOk(reqId, SurrealValue.NoneVal))
        },
        sendHook = () => if blockSend.get() then blocker else null,
      )
      val settings  = ClientSettings.of("ws://localhost:8000/ns/t/db/t/rpc").withPingInterval(Duration.Zero)
      val transport = WebSocketTransport.connectWithOpener(settings, listener => fakeWs.attach(listener)).get(5, TimeUnit.SECONDS)
      try
        val inFlightErr = intercept[Exception] {
          transport.sendRpc(RpcRequest("slow"), 80.millis).get(5, TimeUnit.SECONDS)
        }
        unwrapCause(inFlightErr) shouldBe a[SurrealError.RequestTimedOut]

        blockSend.set(true)
        val stuck  = transport.sendRpc(RpcRequest("slow"), 2.seconds)
        val queued = transport.sendRpc(RpcRequest("slow"), 80.millis)
        val qErr   = intercept[Exception](queued.get(5, TimeUnit.SECONDS))
        unwrapCause(qErr) shouldBe a[SurrealError.NotSent]
        blocker.complete(fakeWs): Unit
        stuck.cancel(false): Unit
      finally transport.close().get(5, TimeUnit.SECONDS)
    }

    "install reconnectFuture before failing in-flight calls and isolate broken session restore on reconnect" in {
      val events        = new CopyOnWriteArrayList[ObserverEvent]()
      val connectionNum = new AtomicInteger(0)
      val brokenSid     = UUID.randomUUID()
      val healthySid    = UUID.randomUUID()
      val wsRef         = new AtomicReference[FakeWebSocket](null)

      def open(listener: WebSocket.Listener): CompletableFuture[WebSocket] =
        val num = connectionNum.incrementAndGet()
        val ws  = new FakeWebSocket(onRequest = { (reqId, method, sidOpt, reply) =>
          method match
            case "version"      => reply(encodeRpcOk(reqId, SurrealValue.Str("surrealdb-4.0.2")))
            case "attach"       => reply(encodeRpcOk(reqId, SurrealValue.NoneVal))
            case "detach"       => reply(encodeRpcOk(reqId, SurrealValue.NoneVal))
            case "authenticate" =>
              if num >= 2 && sidOpt.contains(brokenSid) then
                reply(
                  encodeRpcErr(
                    reqId,
                    SurrealValue.obj(
                      "code"    -> SurrealValue.Int64(-32002L),
                      "kind"    -> SurrealValue.Str("NotAllowed"),
                      "message" -> SurrealValue.Str("token expired"),
                      "details" -> SurrealValue.obj("kind" -> SurrealValue.Str("Auth"), "details" -> SurrealValue.obj("kind" -> SurrealValue.Str("TokenExpired"))),
                    ),
                  )
                )
              else reply(encodeRpcOk(reqId, SurrealValue.NoneVal))
            case "hang"         => ()
            case "ping"         => reply(encodeRpcOk(reqId, SurrealValue.Str(s"pong-$num")))
            case _              => reply(encodeRpcOk(reqId, SurrealValue.NoneVal))
        })
        wsRef.set(ws)
        ws.attach(listener)

      val settings  = ClientSettings
        .of("ws://localhost:8000/ns/t/db/t/rpc")
        .withPingInterval(Duration.Zero)
        .withReconnect(ReconnectPolicy(enabled = true, initialDelay = 10.millis, maxDelay = 50.millis, jitterFactor = 0.0))
      val transport = WebSocketTransport.connectWithOpener(settings, open, eventSink = ev => events.add(ev): Unit).get(5, TimeUnit.SECONDS)
      try
        transport.registerSession(SessionSnapshot(brokenSid, auth = Auth.Token("expired-jwt"), tokens = Some(Tokens("expired-jwt", None))))
        transport.registerSession(SessionSnapshot(healthySid, auth = Auth.Token("valid-jwt"), tokens = Some(Tokens("valid-jwt", None))))

        val retryResult = new CompletableFuture[CborSlice]()
        val inFlight    = transport.sendRpc(RpcRequest("hang"), 5.seconds)
        inFlight.whenComplete { (_, ex) =>
          if ex != null then
            transport.sendRpc(RpcRequest("ping"), 5.seconds).whenComplete { (sl, e2) =>
              if e2 != null then retryResult.completeExceptionally(e2): Unit
              else retryResult.complete(sl): Unit
            }: Unit
        }: Unit

        wsRef.get().simulateDrop()

        val afterRetry = retryResult.get(5, TimeUnit.SECONDS)
        val rdr        = new CborReader(afterRetry.bytes, afterRetry.end, true)
        rdr.seek(afterRetry.start)
        rdr.readString(FieldPath.Root) shouldBe Right("pong-2")

        val healthyRes = transport.sendRpc(RpcRequest("ping", sessionId = Some(healthySid)), 5.seconds).get(5, TimeUnit.SECONDS)
        val hr         = new CborReader(healthyRes.bytes, healthyRes.end, true)
        hr.seek(healthyRes.start)
        hr.readString(FieldPath.Root) shouldBe Right("pong-2")

        val brokenErr = intercept[Exception] {
          transport.sendRpc(RpcRequest("ping", sessionId = Some(brokenSid)), 5.seconds).get(5, TimeUnit.SECONDS)
        }
        unwrapCause(brokenErr) shouldBe a[SurrealError.TokenExpired]

        val evs      = Vector.newBuilder[ObserverEvent]
        events.forEach(evs += _)
        val recorded = evs.result()
        recorded.exists(_.isInstanceOf[ObserverEvent.Connected]) shouldBe true
        recorded.exists(_.isInstanceOf[ObserverEvent.Disconnected]) shouldBe true
        recorded.exists(_.isInstanceOf[ObserverEvent.Reconnecting]) shouldBe true
      finally transport.close().get(5, TimeUnit.SECONDS)
    }

    "not leak pendingLive entries when no live open is in flight" in {
      val fakeWs    = new FakeWebSocket(onRequest = { (reqId, method, _, reply) =>
        method match
          case "version" => reply(encodeRpcOk(reqId, SurrealValue.Str("surrealdb-4.0.2")))
          case _         => reply(encodeRpcOk(reqId, SurrealValue.NoneVal))
      })
      val settings  = ClientSettings.of("ws://localhost:8000/ns/t/db/t/rpc").withPingInterval(Duration.Zero)
      val transport = WebSocketTransport.connectWithOpener(settings, listener => fakeWs.attach(listener)).get(5, TimeUnit.SECONDS)
      try
        var i = 0
        while i < 200 do
          fakeWs.pushRawNotification(UUID.randomUUID(), "CREATE", SurrealValue.obj("n" -> SurrealValue.Int64(i.toLong)))
          i += 1
        transport.pendingLiveCount shouldBe 0

        transport.beginLiveOpen()
        val id = UUID.randomUUID()
        fakeWs.pushRawNotification(id, "CREATE", SurrealValue.obj("n" -> SurrealValue.Int64(1L)))
        transport.pendingLiveCount shouldBe 1
        transport.endLiveOpen()
        transport.pendingLiveCount shouldBe 0
      finally transport.close().get(5, TimeUnit.SECONDS)
    }

    "shut down scheduler thread when start fails" in {
      val settings = ClientSettings.of("ws://localhost:8000/ns/t/db/t/rpc").withPingInterval(Duration.Zero)
      val failedWs = new FakeWebSocket(onRequest = { (reqId, _, _, reply) =>
        reply(
          encodeRpcErr(
            reqId,
            SurrealValue.obj("code" -> SurrealValue.Int64(-32002L), "kind" -> SurrealValue.Str("NotAllowed"), "message" -> SurrealValue.Str("bad auth")),
          )
        )
      })
      val before   = Thread.getAllStackTraces.keySet().stream().filter(_.getName == "surreal4s-transport-scheduler").count()
      val fut      = WebSocketTransport.connectWithOpener(settings, listener => failedWs.attach(listener))
      intercept[Exception](fut.get(5, TimeUnit.SECONDS))
      Thread.sleep(50L)
      val after    = Thread.getAllStackTraces.keySet().stream().filter(_.getName == "surreal4s-transport-scheduler").count()
      after should be <= before
    }
  }

object TransportSpec:
  private def unwrapCause(ex: Throwable): Throwable =
    ex.getCause match
      case null  => ex
      case cause => unwrapCause(cause)

  private def encodeRpcOk(reqId: Long, result: SurrealValue): Array[Byte] =
    val w = new CborWriter(128, true)
    w.writeMapHeader(2)
    w.writeText("id")
    w.writeInt64(reqId)
    w.writeText("result")
    w.writeValue(result)
    w.toByteArray

  private def encodeRpcErr(reqId: Long, err: SurrealValue): Array[Byte] =
    val w = new CborWriter(128, true)
    w.writeMapHeader(2)
    w.writeText("id")
    w.writeInt64(reqId)
    w.writeText("error")
    w.writeValue(err)
    w.toByteArray

  private final class FakeWebSocket(
      onRequest: (Long, String, Option[UUID], Array[Byte] => Unit) => Unit,
      sendHook: () => CompletableFuture[WebSocket] = () => null,
  ) extends WebSocket:
    private val listenerRef = new AtomicReference[WebSocket.Listener](null)
    private val aborted     = new AtomicBoolean(false)

    def attach(listener: WebSocket.Listener): CompletableFuture[WebSocket] =
      listenerRef.set(listener)
      CompletableFuture.completedFuture(this)

    def simulateDrop(): Unit =
      val l = listenerRef.get()
      if l != null
      then l.onClose(this, 1006, "simulated drop"): Unit

    def pushRawNotification(liveId: UUID, action: String, result: SurrealValue): Unit =
      val w = new CborWriter(128, true)
      w.writeMapHeader(1)
      w.writeText("result")
      w.writeValue(
        SurrealValue.obj(
          "id"     -> SurrealValue.Uuid(liveId),
          "action" -> SurrealValue.Str(action),
          "result" -> result,
        )
      )
      val l = listenerRef.get()
      if l != null
      then l.onBinary(this, ByteBuffer.wrap(w.toByteArray), true): Unit

    def sendBinary(data: ByteBuffer, last: Boolean): CompletableFuture[WebSocket] =
      val hook = sendHook()
      if hook != null then return hook
      val arr  = new Array[Byte](data.remaining())
      data.get(arr): Unit
      val env  = CborCodec.decodeValue(arr).toOption.get
      val id   = env.field("id").collect { case SurrealValue.Int64(n) => n }.get
      val meth = env.field("method").collect { case SurrealValue.Str(s) => s }.get
      val sid  = env.field("session").collect { case SurrealValue.Uuid(u) => u }
      onRequest(
        id,
        meth,
        sid,
        replyBytes => {
          val l = listenerRef.get()
          if l != null && !aborted.get()
          then l.onBinary(this, ByteBuffer.wrap(replyBytes), true): Unit
        },
      )
      CompletableFuture.completedFuture(this)

    def sendText(data: CharSequence, last: Boolean): CompletableFuture[WebSocket] = CompletableFuture.completedFuture(this)
    def sendPing(message: ByteBuffer): CompletableFuture[WebSocket]               = CompletableFuture.completedFuture(this)
    def sendPong(message: ByteBuffer): CompletableFuture[WebSocket]               = CompletableFuture.completedFuture(this)
    def sendClose(statusCode: Int, reason: String): CompletableFuture[WebSocket]  = CompletableFuture.completedFuture(this)
    def request(n: Long): Unit                                                    = ()
    def getSubprotocol: String                                                    = "cbor.2"
    def isOutputClosed: Boolean                                                   = aborted.get()
    def isInputClosed: Boolean                                                    = aborted.get()
    def abort(): Unit                                                             = aborted.set(true)
