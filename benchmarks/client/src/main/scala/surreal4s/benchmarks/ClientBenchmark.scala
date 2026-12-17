package surreal4s.benchmarks

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

import scala.compiletime.uninitialized

import org.openjdk.jmh.annotations.*

import cats.effect.IO
import com.surrealdb.Surreal
import rapid.Task as RapidTask
import zio.{Runtime, Task, Unsafe}
import com.surrealdb.signin.RootCredential
import com.surrealdb.{RecordId as SdkRecordId, UpType}
import kyo.{AllowUnsafe, Duration as KyoDuration, KyoApp, Sync as KyoSync}

import surreal4s.runtime.zio.ZioStream
import surreal4s.runtime.cats.CatsStream
import surreal4s.runtime.rapid.RapidStream
import surreal4s.runtime.kyo.{KIO, KStream}
import surreal4s.benchmarks.sdk.{SdkDelivery, SdkItem, SdkOrder}
import surreal4s.{ClientSettings, Edge, Effect, Record, StreamBridge, SurrealClient, Table}

import scala.concurrent.duration.given
import scala.jdk.CollectionConverters.given
import cats.effect.unsafe.implicits.given
import surreal4s.runtime.zio.ZioInstances.given
import surreal4s.runtime.kyo.KyoInstances.given
import surreal4s.runtime.cats.CatsInstances.given
import surreal4s.runtime.rapid.RapidInstances.given

trait ClientOps:
  type Found

  def findOne(number: Int): Found
  def findUpTo(revision: Int, limit: Int): Seq[Found]
  def follow(number: Int): Seq[Found]
  def insertOne(order: Order): Any
  def insertMany(orders: Seq[Order]): Any
  def updateOne(number: Int, total: Double): Any
  def totals(found: Seq[Found]): Seq[Double]
  def close(): Unit

object ClientOps:
  val Endpoint  = "ws://127.0.0.1:8000"
  val Documents = 1000
  val Linked    = 20

  private given AllowUnsafe = AllowUnsafe.embrace.danger

  private type Run[F[*]] = [A] => F[A] => A

  private val runCats: Run[IO]         = [A] => (io: IO[A]) => io.unsafeRunSync()
  private val runZio: Run[Task]        = [A] => (task: Task[A]) => Unsafe.unsafe(u ?=> Runtime.default.unsafe.run(task).getOrThrow())
  private val runRapid: Run[RapidTask] = [A] => (task: RapidTask[A]) => task.sync()
  private val runKyo: Run[KIO]         = [A] => (io: KIO[A]) => KyoSync.Unsafe.evalOrThrow(KyoApp.runAndBlock(KyoDuration.fromScala(30.seconds))(io))

  def named(stack: String): ClientOps =
    stack match
      case "java-sdk"        => SdkOps()
      case "surreal4s-cats"  => surreal4s[IO, CatsStream[IO]](runCats)
      case "surreal4s-zio"   => surreal4s[Task, ZioStream](runZio)
      case "surreal4s-rapid" => surreal4s[RapidTask, RapidStream](runRapid)
      case "surreal4s-kyo"   => surreal4s[KIO, KStream](runKyo)

  private def surreal4s[F[*], S[*]](run: Run[F])(using Effect[F], StreamBridge[F, S]): ClientOps =
    new ClientOps:
      type Found = Record[Order]

      private val orders   = Table[Order]("purchase")
      private val inserted = Table[Order]("inserted")
      private val next     = Edge.label[Order, Order]("followed_by")
      private val amount   = orders.field(_.total)
      private val client   = run(SurrealClient.connect[F, S](ClientSettings.of(s"$Endpoint/ns/bench/db/bench/rpc").withRootAuth("root", "root")))

      def findOne(number: Int): Found                     = run(client.select(orders.id(number.toLong))).get
      def findUpTo(revision: Int, limit: Int): Seq[Found] = run(client.select(orders).where(_.revision < revision).limit(limit).all)
      def follow(number: Int): Seq[Found]                 = run(client.select(orders.id(number.toLong) -> next -> orders).all)
      def insertOne(order: Order): Any                    = run(client.create(inserted, order))
      def insertMany(batch: Seq[Order]): Any              = run(client.insert(inserted, batch))
      def updateOne(number: Int, value: Double): Any      = run(client.patch(orders.id(number.toLong), amount.set(value)))
      def totals(found: Seq[Found]): Seq[Double]          = found.map(_.value.total)
      def close(): Unit                                   = run(client.close)

end ClientOps

final class SdkOps extends ClientOps:
  type Found = SdkOrder

  private val client = Surreal()
  client.connect(ClientOps.Endpoint): Unit
  client.signin(RootCredential("root", "root")): Unit
  client.query("DEFINE NAMESPACE IF NOT EXISTS bench; USE NS bench; DEFINE DATABASE IF NOT EXISTS bench"): Unit
  client.useNs("bench").useDb("bench"): Unit

  def seed(): Unit =
    client.query("REMOVE TABLE IF EXISTS purchase; REMOVE TABLE IF EXISTS followed_by; DEFINE TABLE followed_by TYPE RELATION"): Unit
    clearInserted()
    (0 until ClientOps.Documents).foreach(n => client.create(SdkRecordId("purchase", n.toLong), SdkOps.from(Order.numbered(n))))
    client.query(
      s"FOR $$n IN 0..${ClientOps.Documents} { FOR $$i IN 1..=${ClientOps.Linked} { " +
        s"LET $$a = type::record('purchase', $$n); LET $$b = type::record('purchase', ($$n + $$i) % ${ClientOps.Documents}); RELATE $$a->followed_by->$$b; } }"
    ): Unit
  end seed

  def clearInserted(): Unit = client.query("REMOVE TABLE IF EXISTS inserted; DEFINE TABLE inserted"): Unit

  def findOne(number: Int): SdkOrder = client.select(classOf[SdkOrder], SdkRecordId("purchase", number.toLong)).get

  def findUpTo(revision: Int, limit: Int): Seq[SdkOrder] =
    read("SELECT * FROM purchase WHERE revision < $revision LIMIT $limit", Map("revision" -> revision, "limit" -> limit))

  def follow(number: Int): Seq[SdkOrder] =
    read("SELECT VALUE ->followed_by->purchase.* FROM ONLY $from", Map("from" -> SdkRecordId("purchase", number.toLong)))

  def insertOne(order: Order): Any = client.create(classOf[SdkOrder], "inserted", SdkOps.from(order))

  def insertMany(orders: Seq[Order]): Any = client.insert(classOf[SdkOrder], "inserted", orders.map(SdkOps.from)*)

  def updateOne(number: Int, total: Double): Any =
    client.update(classOf[SdkOrder], SdkRecordId("purchase", number.toLong), UpType.MERGE, java.util.Map.of("total", total).asInstanceOf[SdkOrder])

  def totals(found: Seq[SdkOrder]): Seq[Double] = found.map(_.total)
  def close(): Unit                             = client.close()

  private def read(sql: String, params: Map[String, Any]): Seq[SdkOrder] =
    val found  = client.query(sql, params.asJava).take(0).getArray
    val orders = Vector.newBuilder[SdkOrder]
    found.iterator(classOf[SdkOrder]).forEachRemaining(order => orders += order)
    orders.result()

object SdkOps:
  def from(order: Order): SdkOrder =
    SdkOrder(
      order.customer,
      order.email,
      order.status,
      order.currency,
      order.total,
      order.paid,
      order.revision,
      order.note,
      order.tags.asJava,
      SdkDelivery(order.delivery.street, order.delivery.city, order.delivery.zip, order.delivery.country),
      order.items.map(item => SdkItem(item.sku, item.title, item.quantity, item.price)).asJava,
    )

@State(Scope.Benchmark)
@BenchmarkMode(Array(Mode.AverageTime))
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 5, time = 2)
@Fork(3)
class ClientBenchmark:
  import ClientOps.*

  @Param(Array("java-sdk", "surreal4s-cats", "surreal4s-zio", "surreal4s-rapid", "surreal4s-kyo"))
  var stack: String = uninitialized

  private val batch   = List.tabulate(100)(Order.numbered)
  private val counter = AtomicInteger(0)

  private var admin: SdkOps     = uninitialized
  private var client: ClientOps = uninitialized

  @Setup(Level.Trial)
  def setUp(): Unit =
    admin = SdkOps()
    admin.seed()
    client = ClientOps.named(stack)
    val expected = List.tabulate(Documents)(Order.numbered(_).total)
    checked(client, expected)

  private def checked(ops: ClientOps, expected: Seq[Double]): Unit =
    require(ops.totals(ops.findUpTo(10, Documents)).sorted == expected, s"$stack does not read the orders back")
    require(ops.totals(ops.follow(0)).sorted == expected.slice(1, Linked + 1), s"$stack does not follow the edges")

  @Setup(Level.Iteration)
  def clear(): Unit = admin.clearInserted()

  @TearDown(Level.Trial)
  def tearDown(): Unit =
    client.close()
    admin.close()

  private def next(): Int = counter.getAndIncrement() % Documents

  @Benchmark def findOne(): Any       = client.findOne(next())
  @Benchmark def findHundred(): Any   = client.findUpTo(10, 100)
  @Benchmark def findThousand(): Any  = client.findUpTo(10, Documents)
  @Benchmark def followTwenty(): Any  = client.follow(next())
  @Benchmark def insertOne(): Any     = client.insertOne(Order.numbered(next()))
  @Benchmark def insertHundred(): Any = client.insertMany(batch)
  @Benchmark def updateOne(): Any     = client.updateOne(next(), counter.get().toDouble + 0.5)
