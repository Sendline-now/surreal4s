package surreal4s

import java.net.URI
import javax.net.ssl.SSLContext

import scala.concurrent.duration.*

import surreal4s.codec.FieldNaming

enum Auth:
  case None
  case Root(username: String, password: String)
  case Namespace(namespace: String, username: String, password: String)
  case Database(namespace: String, database: String, username: String, password: String)
  case Record(namespace: String, database: String, access: String, params: Map[String, SurrealValue])
  case Token(token: String)

  override def toString: String =
    this match
      case None                      => "Auth.None"
      case Root(_, _)                => "Auth.Root(***)"
      case Namespace(ns, _, _)       => s"Auth.Namespace($ns, ***)"
      case Database(ns, db, _, _)    => s"Auth.Database($ns, $db, ***)"
      case Record(ns, db, access, _) => s"Auth.Record($ns, $db, $access, ***)"
      case Token(_)                  => "Auth.Token(***)"

final case class Tokens(access: String, refresh: Option[String]):
  override def toString: String =
    if refresh.isDefined
    then "Tokens(access=***, refresh=Some(***))"
    else "Tokens(access=***, refresh=None)"

final case class ServerVersion(raw: String, major: Int, minor: Int, patch: Int)

object ServerVersion:
  private val Pattern = """(?:surrealdb-)?(\d+)\.(\d+)\.(\d+)(?:[-+].*)?""".r

  def parse(raw: String): Either[SurrealError.UnsupportedServerVersion, ServerVersion] =
    raw.trim match
      case Pattern(maj, min, pat) =>
        val major = maj.toInt
        val minor = min.toInt
        val patch = pat.toInt
        if major == 4
        then Right(ServerVersion(raw.trim, major, minor, patch))
        else Left(SurrealError.UnsupportedServerVersion(raw.trim))
      case other                  =>
        Left(SurrealError.UnsupportedServerVersion(other))

final case class ReconnectPolicy(
    enabled: Boolean = true,
    initialDelay: FiniteDuration = 100.millis,
    maxDelay: FiniteDuration = 10.seconds,
    multiplier: Double = 2.0,
    jitterFactor: Double = 0.2,
    maxAttempts: Option[Int] = None,
):
  require(initialDelay >= Duration.Zero, "initialDelay must be non-negative")
  require(maxDelay >= initialDelay, "maxDelay must be >= initialDelay")
  require(multiplier >= 1.0, "multiplier must be >= 1.0")
  require(jitterFactor >= 0.0 && jitterFactor <= 1.0, "jitterFactor must be in [0.0, 1.0]")
  require(maxAttempts.forall(_ >= 0), "maxAttempts must be non-negative")

  def delayForAttempt(attempt: Int, randomUnit: Double): FiniteDuration =
    val exp     = math.pow(multiplier, math.max(0, attempt - 1).toDouble)
    val baseMs  = math.min(maxDelay.toMillis.toDouble, initialDelay.toMillis.toDouble * exp)
    val delta   = baseMs * jitterFactor * ((randomUnit * 2.0) - 1.0)
    val finalMs = math.max(0L, math.round(baseMs + delta))
    finalMs.millis

object ReconnectPolicy:
  val default: ReconnectPolicy  = ReconnectPolicy()
  val disabled: ReconnectPolicy = ReconnectPolicy(enabled = false)

final case class StreamBufferOptions(
    capacity: Int = 256,
    livePendingCapacity: Int = 1024,
):
  require(capacity > 0, "stream buffer capacity must be positive")
  require(livePendingCapacity > 0, "live pending buffer capacity must be positive")

object StreamBufferOptions:
  val default: StreamBufferOptions = StreamBufferOptions()

final case class QueryOptions(
    timeout: Option[FiniteDuration] = None,
)

object QueryOptions:
  val default: QueryOptions = QueryOptions()

final case class RetryPolicy(
    maxRetries: Int = 0,
    initialDelay: FiniteDuration = 25.millis,
    maxDelay: FiniteDuration = 2.seconds,
    multiplier: Double = 2.0,
    jitterFactor: Double = 0.2,
):
  require(maxRetries >= 0, "maxRetries must be non-negative")
  require(initialDelay >= Duration.Zero, "initialDelay must be non-negative")
  require(maxDelay >= initialDelay, "maxDelay must be >= initialDelay")
  require(multiplier >= 1.0, "multiplier must be >= 1.0")
  require(jitterFactor >= 0.0 && jitterFactor <= 1.0, "jitterFactor must be in [0.0, 1.0]")

  def delayForRetry(attempt: Int, randomUnit: Double): FiniteDuration =
    val exp     = math.pow(multiplier, math.max(0, attempt - 1).toDouble)
    val baseMs  = math.min(maxDelay.toMillis.toDouble, initialDelay.toMillis.toDouble * exp)
    val delta   = baseMs * jitterFactor * ((randomUnit * 2.0) - 1.0)
    val finalMs = math.max(0L, math.round(baseMs + delta))
    finalMs.millis

object RetryPolicy:
  val none: RetryPolicy    = RetryPolicy(maxRetries = 0)
  val default: RetryPolicy = RetryPolicy(maxRetries = 3)

final case class ClientSettings(
    endpoint: URI,
    namespace: Option[String] = None,
    database: Option[String] = None,
    auth: Auth = Auth.None,
    initialVariables: Map[String, SurrealValue] = Map.empty,
    connectTimeout: FiniteDuration = 10.seconds,
    requestTimeout: FiniteDuration = 30.seconds,
    pingInterval: FiniteDuration = 30.seconds,
    pongTimeout: FiniteDuration = 10.seconds,
    maxMessageBytes: Int = ClientSettings.DefaultMaxMessageBytes,
    expiryMargin: FiniteDuration = 60.seconds,
    reconnect: ReconnectPolicy = ReconnectPolicy.default,
    streamBuffer: StreamBufferOptions = StreamBufferOptions.default,
    fieldNaming: FieldNaming = FieldNaming.default,
    sslContext: Option[SSLContext] = None,
    headers: Map[String, String] = Map.empty,
):
  require(
    endpoint.getScheme == "ws" || endpoint.getScheme == "wss",
    s"SurrealDB WebSocket endpoint must use ws:// or wss:// scheme, got '${endpoint.getScheme}'",
  )
  require(
    maxMessageBytes >= 1024 && maxMessageBytes <= ClientSettings.HardMaxMessageBytes,
    s"maxMessageBytes must be between 1024 and ${ClientSettings.HardMaxMessageBytes}, got $maxMessageBytes",
  )
  require(connectTimeout > Duration.Zero, "connectTimeout must be positive")
  require(requestTimeout > Duration.Zero, "requestTimeout must be positive")
  require(pingInterval >= Duration.Zero, "pingInterval must be non-negative")
  require(pongTimeout > Duration.Zero, "pongTimeout must be positive")
  require(expiryMargin >= Duration.Zero, "expiryMargin must be non-negative")

  val urlScope: (Option[String], Option[String]) = ClientSettings.parseUrlScope(endpoint)
  val isUrlScoped: Boolean                       = urlScope._1.isDefined || urlScope._2.isDefined

  def effectiveNamespace: Option[String] = urlScope._1.orElse(namespace)
  def effectiveDatabase: Option[String]  = urlScope._2.orElse(database)

  def withNamespace(ns: String): ClientSettings                                                                 = copy(namespace = Some(ns))
  def withDatabase(db: String): ClientSettings                                                                  = copy(database = Some(db))
  def withNamespaceAndDatabase(ns: String, db: String): ClientSettings                                          = copy(namespace = Some(ns), database = Some(db))
  def withAuth(value: Auth): ClientSettings                                                                     = copy(auth = value)
  def withRootAuth(username: String, password: String): ClientSettings                                          = copy(auth = Auth.Root(username, password))
  def withNamespaceAuth(ns: String, username: String, password: String): ClientSettings                         =
    copy(auth = Auth.Namespace(ns, username, password))
  def withDatabaseAuth(ns: String, db: String, username: String, password: String): ClientSettings              =
    copy(auth = Auth.Database(ns, db, username, password))
  def withRecordAuth(ns: String, db: String, access: String, params: Map[String, SurrealValue]): ClientSettings =
    copy(auth = Auth.Record(ns, db, access, params))
  def withToken(token: String): ClientSettings                                                                  = copy(auth = Auth.Token(token))
  def withVariable(name: String, value: SurrealValue): ClientSettings                                           = copy(initialVariables = initialVariables.updated(name, value))
  def withConnectTimeout(timeout: FiniteDuration): ClientSettings                                               = copy(connectTimeout = timeout)
  def withRequestTimeout(timeout: FiniteDuration): ClientSettings                                               = copy(requestTimeout = timeout)
  def withPingInterval(interval: FiniteDuration): ClientSettings                                                = copy(pingInterval = interval)
  def withPongTimeout(timeout: FiniteDuration): ClientSettings                                                  = copy(pongTimeout = timeout)
  def withMaxMessageBytes(bytes: Int): ClientSettings                                                           = copy(maxMessageBytes = bytes)
  def withExpiryMargin(margin: FiniteDuration): ClientSettings                                                  = copy(expiryMargin = margin)
  def withReconnect(policy: ReconnectPolicy): ClientSettings                                                    = copy(reconnect = policy)
  def withoutReconnect: ClientSettings                                                                          = copy(reconnect = ReconnectPolicy.disabled)
  def withStreamBuffer(options: StreamBufferOptions): ClientSettings                                            = copy(streamBuffer = options)
  def withFieldNaming(naming: FieldNaming): ClientSettings                                                      = copy(fieldNaming = naming)
  def withSslContext(context: SSLContext): ClientSettings                                                       = copy(sslContext = Some(context))
  def withHeader(name: String, value: String): ClientSettings                                                   = copy(headers = headers.updated(name, value))

  override def toString: String =
    s"ClientSettings(endpoint=$endpoint, namespace=$effectiveNamespace, database=$effectiveDatabase, auth=$auth)"

object ClientSettings:
  val DefaultMaxMessageBytes: Int = 16 * 1024 * 1024
  val HardMaxMessageBytes: Int    = 128 * 1024 * 1024

  def of(url: String): ClientSettings =
    ClientSettings(URI.create(url))

  private[surreal4s] def parseUrlScope(uri: URI): (Option[String], Option[String]) =
    val rawPath = Option(uri.getRawPath).getOrElse("")
    val segs    = rawPath.split('/').filter(_.nonEmpty).toVector
    segs match
      case Vector("ns", ns, "db", db, "rpc") => (Some(decodeSegment(ns)), Some(decodeSegment(db)))
      case Vector("ns", ns, "rpc")           => (Some(decodeSegment(ns)), None)
      case _                                 => (None, None)

  private def decodeSegment(seg: String): String =
    java.net.URLDecoder.decode(seg, java.nio.charset.StandardCharsets.UTF_8)
