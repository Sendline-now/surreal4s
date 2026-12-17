package surreal4s.internal

import java.util.Base64
import java.time.Instant
import java.nio.charset.StandardCharsets

private[surreal4s] object JwtExpiry:
  private val ExpPattern = """"exp"\s*:\s*(\d+)""".r

  def extractExpiry(jwt: String): Option[Instant] =
    val firstDot = jwt.indexOf('.')
    if firstDot <= 0
    then None
    else
      val secondDot = jwt.indexOf('.', firstDot + 1)
      if secondDot <= firstDot + 1
      then None
      else
        val payloadPart = jwt.substring(firstDot + 1, secondDot)
        try
          val decoded = new String(Base64.getUrlDecoder.decode(payloadPart), StandardCharsets.UTF_8)
          ExpPattern.findFirstMatchIn(decoded).flatMap { m =>
            m.group(1).toLongOption.map(Instant.ofEpochSecond)
          }
        catch case _: IllegalArgumentException => None
