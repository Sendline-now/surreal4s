package surreal4s.internal

import java.util.ArrayDeque
import java.util.concurrent.CompletableFuture

import surreal4s.SurrealError

private[surreal4s] final class BoundedAsyncQueue[A](val capacity: Int):
  private val lock    = new AnyRef
  private val queue   = new ArrayDeque[A](math.min(capacity, 64))
  private var waiter  = Option.empty[CompletableFuture[Option[Vector[A]]]]
  private var closed  = false
  private var failure = Option.empty[Throwable]

  def offer(item: A): Boolean =
    var toComplete: CompletableFuture[Option[Vector[A]]] = null
    var overflowed                                       = false
    lock.synchronized {
      if closed || failure.isDefined then return false
      waiter match
        case Some(fut) =>
          waiter = None
          toComplete = fut
        case None      =>
          if queue.size() >= capacity then
            failure = Some(SurrealError.SlowConsumer(capacity))
            closed = true
            overflowed = true
          else queue.addLast(item)
    }
    if toComplete != null then
      toComplete.complete(Some(Vector(item))): Unit
      true
    else !overflowed
  end offer

  def complete(): Unit =
    var toComplete: CompletableFuture[Option[Vector[A]]] = null
    lock.synchronized {
      if !closed then
        closed = true
        if queue.isEmpty then
          waiter.foreach { fut =>
            waiter = None
            toComplete = fut
          }
    }
    if toComplete != null
    then toComplete.complete(None): Unit

  def fail(error: Throwable): Unit =
    var toComplete: CompletableFuture[Option[Vector[A]]] = null
    lock.synchronized {
      if failure.isEmpty then
        failure = Some(error)
        closed = true
        waiter.foreach { fut =>
          waiter = None
          toComplete = fut
        }
    }
    if toComplete != null
    then toComplete.completeExceptionally(error): Unit

  def pullBatch(maxBatch: Int = 64): CompletableFuture[Option[Vector[A]]] =
    lock.synchronized {
      if !queue.isEmpty then
        val bld = Vector.newBuilder[A]
        var n   = 0
        while !queue.isEmpty && n < maxBatch do
          bld += queue.removeFirst()
          n += 1
        CompletableFuture.completedFuture(Some(bld.result()))
      else
        failure match
          case Some(err)      =>
            CompletableFuture.failedFuture(err)
          case None if closed =>
            CompletableFuture.completedFuture(None)
          case None           =>
            val fut = new CompletableFuture[Option[Vector[A]]]()
            waiter = Some(fut)
            fut.whenComplete { (_, ex) =>
              if ex != null then
                lock.synchronized {
                  if waiter.contains(fut)
                  then waiter = None
                }
            }: Unit
            fut
    }

  def isClosed: Boolean =
    lock.synchronized(closed || failure.isDefined)
