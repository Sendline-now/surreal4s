package surreal4s.it

import java.util.UUID

import scala.util.control.NonFatal

import cats.effect.IO
import cats.effect.unsafe.implicits.global
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.utility.DockerImageName

import surreal4s.{ClientSettings, SurrealClient}
import surreal4s.runtime.cats.*
import surreal4s.runtime.cats.CatsInstances.given
import surreal4s.sql.{Identifier, Sql}

final class SurrealTestServer private (
    val host: String,
    val port: Int,
    private val container: Option[GenericContainer[?]],
) extends AutoCloseable:

  private lazy val adminClient: SurrealClient[IO, CatsStream[IO]] =
    SurrealClient
      .connect[IO, CatsStream[IO]](ClientSettings.of(wsUrl("main", "main")).withRootAuth("root", "root"))
      .unsafeRunSync()

  def wsUrl(ns: String, db: String): String =
    s"ws://$host:$port/ns/$ns/db/$db/rpc"

  def unscopedWsUrl: String =
    s"ws://$host:$port/rpc"

  def freshNamespace(prefix: String): (String, String) =
    val tag = UUID.randomUUID().toString.replace("-", "").take(12)
    val ns  = s"${prefix}_ns_$tag"
    val db  = s"${prefix}_db_$tag"
    provision(ns, db)
    (ns, db)

  def provision(ns: String, db: String): Unit =
    val nsEsc = Identifier.escape(ns)
    val dbEsc = Identifier.escape(db)
    val ddl   = Sql.unsafeRaw(s"DEFINE NAMESPACE IF NOT EXISTS $nsEsc; USE NS $nsEsc; DEFINE DATABASE IF NOT EXISTS $dbEsc; USE NS main DB main;")
    adminClient.execute(ddl).unsafeRunSync()

  def close(): Unit =
    try adminClient.close.unsafeRunSync()
    catch case NonFatal(_) => ()
    container.foreach(_.stop())

object SurrealTestServer:
  val DefaultImage: String = "surrealdb/surrealdb:v4.0.2"

  def start(): SurrealTestServer =
    sys.env.get("SURREAL4S_TEST_ENDPOINT").filter(_.nonEmpty) match
      case Some(endpoint) =>
        val parts = endpoint.split(':')
        require(parts.length == 2, s"SURREAL4S_TEST_ENDPOINT must be host:port, got '$endpoint'")
        new SurrealTestServer(parts(0), parts(1).toInt, None)
      case None           =>
        val image     = sys.env.getOrElse("SURREAL4S_TEST_IMAGE", DefaultImage)
        val container = new GenericContainer(DockerImageName.parse(image))
        container.withExposedPorts(8000): Unit
        container.withCommand("start", "--user", "root", "--pass", "root", "--bind", "0.0.0.0:8000", "memory"): Unit
        container.waitingFor(Wait.forHttp("/health").forPort(8000).forStatusCode(200)): Unit
        container.start()
        new SurrealTestServer(container.getHost, container.getMappedPort(8000), Some(container))
