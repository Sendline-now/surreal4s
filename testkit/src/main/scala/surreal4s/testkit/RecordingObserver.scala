package surreal4s.testkit

import java.util.concurrent.CopyOnWriteArrayList

import surreal4s.{Effect, Observer, ObserverEvent}

final class RecordingObserver[F[*]](using F: Effect[F]) extends Observer[F]:
  private val recorded = new CopyOnWriteArrayList[ObserverEvent]()

  def onEvent(event: ObserverEvent): F[Unit] =
    F.delay(recorded.add(event): Unit)

  def events: Vector[ObserverEvent] =
    val bld = Vector.newBuilder[ObserverEvent]
    recorded.forEach(bld += _)
    bld.result()

  def clear(): Unit =
    recorded.clear()
