package surreal4s.testkit

import java.net.{InetAddress, ServerSocket, Socket}
import java.util.concurrent.{CopyOnWriteArrayList, Executors}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong}

final class FaultProxy(targetHost: String, targetPort: Int) extends AutoCloseable:
  private val server      = new ServerSocket(0, 64, InetAddress.getByName("127.0.0.1"))
  private val running     = new AtomicBoolean(true)
  private val paused      = new AtomicBoolean(false)
  private val pauseLock   = new AnyRef
  private val sockets     = new CopyOnWriteArrayList[Socket]()
  private val connections = new AtomicInteger(0)
  private val relayed     = new AtomicLong(0L)
  private val byteBudget  = new AtomicLong(-1L)
  private val budgetRst   = new AtomicBoolean(true)
  private val executor    = Executors.newCachedThreadPool { r =>
    val t = new Thread(r, "surreal4s-fault-proxy")
    t.setDaemon(true)
    t
  }

  val port: Int = server.getLocalPort

  executor.submit((() => acceptLoop()): Runnable): Unit

  def connectionCount: Int = connections.get()

  def totalBytesRelayed: Long = relayed.get()

  def pause(): Unit = paused.set(true)

  def resume(): Unit =
    paused.set(false)
    pauseLock.synchronized(pauseLock.notifyAll())

  def dropAfterBytes(limit: Long, rst: Boolean = true): Unit =
    budgetRst.set(rst)
    byteBudget.set(limit)

  def clearByteLimit(): Unit =
    byteBudget.set(-1L)

  def cutAll(rst: Boolean = true): Unit =
    sockets.forEach { s =>
      try
        if rst
        then s.setSoLinger(true, 0)
        s.close()
      catch case _: Exception => ()
    }
    sockets.clear()

  def close(): Unit =
    running.set(false)
    resume()
    cutAll(rst = false)
    try server.close()
    catch case _: Exception => ()
    executor.shutdownNow(): Unit

  private def acceptLoop(): Unit =
    while running.get() do
      try
        val client   = server.accept()
        val upstream = new Socket(targetHost, targetPort)
        client.setTcpNoDelay(true)
        upstream.setTcpNoDelay(true)
        sockets.add(client): Unit
        sockets.add(upstream): Unit
        connections.incrementAndGet(): Unit
        executor.submit((() => relay(client, upstream)): Runnable): Unit
        executor.submit((() => relay(upstream, client)): Runnable): Unit
      catch case _: Exception => ()

  private def relay(from: Socket, to: Socket): Unit =
    val buf = new Array[Byte](16384)
    try
      val in  = from.getInputStream
      val out = to.getOutputStream
      var n   = in.read(buf)
      while n != -1 && running.get() do
        waitWhilePaused()
        val budget = byteBudget.get()
        if budget >= 0L then
          val remaining = byteBudget.addAndGet(-n.toLong)
          if remaining <= 0L then
            cutAll(rst = budgetRst.get())
            return
        out.write(buf, 0, n)
        out.flush()
        relayed.addAndGet(n.toLong): Unit
        n = in.read(buf)
    catch case _: Exception => ()
    finally
      try from.close()
      catch case _: Exception => ()
      try to.close()
      catch case _: Exception => ()

  private def waitWhilePaused(): Unit =
    if paused.get() then
      pauseLock.synchronized {
        while paused.get() && running.get() do
          try pauseLock.wait(50L)
          catch case _: InterruptedException => ()
      }
