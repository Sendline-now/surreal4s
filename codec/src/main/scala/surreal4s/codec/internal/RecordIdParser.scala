package surreal4s.codec.internal

import java.util.UUID

import surreal4s.{RecordKey, SurrealValue}

object RecordIdParser:
  private final class ParseFailure(val reason: String) extends RuntimeException(reason, null, false, false)

  def parse(raw: String): Either[String, (String, RecordKey)] =
    try
      val parser = new Parser(raw)
      val table  = parser.readTable()
      parser.expect(':')
      val key    = parser.readKey()
      parser.skipWs()
      if !parser.eof
      then Left(s"Trailing characters in record id")
      else Right((table, key))
    catch
      case e: ParseFailure             => Left(e.reason)
      case _: IllegalArgumentException => Left("Invalid UUID in record id")

  private final class Parser(s: String):
    private var i = 0

    def eof: Boolean = i >= s.length

    def peek: Char = s.charAt(i)

    def skipWs(): Unit =
      while !eof && peek.isWhitespace do i += 1

    def expect(c: Char): Unit =
      if eof || peek != c
      then throw new ParseFailure(s"Expected '$c' at offset $i")
      i += 1

    def readTable(): String =
      if eof
      then throw new ParseFailure("Empty record id")
      peek match
        case '⟨' => readDelimited('⟨', '⟩')
        case '`' => readDelimited('`', '`')
        case _   =>
          val start = i
          while !eof && peek != ':' do i += 1
          val t     = s.substring(start, i)
          if t.isEmpty
          then throw new ParseFailure("Empty table in record id")
          t

    private def readDelimited(open: Char, close: Char): String =
      expect(open)
      val sb = new StringBuilder
      while !eof && peek != close do
        if peek == '\\' then
          i += 1
          if eof
          then throw new ParseFailure("Unterminated escape")
          sb.append(peek): Unit
          i += 1
        else
          sb.append(peek): Unit
          i += 1
      expect(close)
      sb.toString

    def readKey(): RecordKey =
      skipWs()
      if eof
      then throw new ParseFailure("Empty key")
      peek match
        case '['                                                                            => RecordKey.Arr(readArrayElements())
        case '{'                                                                            => RecordKey.Obj(readObjectFields())
        case '⟨'                                                                            => RecordKey.Str(readDelimited('⟨', '⟩'))
        case '`'                                                                            => RecordKey.Str(readDelimited('`', '`'))
        case 'u' if i + 1 < s.length && (s.charAt(i + 1) == '\'' || s.charAt(i + 1) == '"') =>
          i += 1
          val u = readQuoted(peek)
          RecordKey.Uuid(UUID.fromString(u))
        case _                                                                              =>
          val start = i
          while !eof && !",]}".contains(peek) do i += 1
          val tok   = s.substring(start, i).trim
          if tok.isEmpty
          then throw new ParseFailure("Empty key token")
          if tok.matches("-?[0-9]+") then
            try RecordKey.Int64(tok.toLong)
            catch case _: NumberFormatException => RecordKey.Str(tok)
          else RecordKey.Str(tok)
    end readKey

    private def readQuoted(q: Char): String =
      expect(q)
      val sb = new java.lang.StringBuilder
      while !eof && peek != q do
        if peek == '\\' then
          i += 1
          if eof
          then throw new ParseFailure("Unterminated escape")
          peek match
            case 'n'   => sb.append('\n'): Unit; i += 1
            case 'r'   => sb.append('\r'): Unit; i += 1
            case 't'   => sb.append('\t'): Unit; i += 1
            case '\\'  => sb.append('\\'): Unit; i += 1
            case '\''  => sb.append('\''): Unit; i += 1
            case '"'   => sb.append('"'): Unit; i += 1
            case 'u'   =>
              i += 1
              if !eof && peek == '{' then
                i += 1
                val hexStart = i
                while !eof && peek != '}' do i += 1
                val hex      = s.substring(hexStart, i)
                expect('}')
                val cp       = parseHex(hex)
                if (cp >= 0xd800 && cp <= 0xdfff) || cp > 0x10ffff
                then throw new ParseFailure(s"Invalid unicode code point: $hex")
                sb.appendCodePoint(cp): Unit
              else
                if i + 4 > s.length
                then throw new ParseFailure("Truncated unicode escape")
                val hex = s.substring(i, i + 4)
                i += 4
                val cp  = parseHex(hex)
                if cp >= 0xd800 && cp <= 0xdfff
                then throw new ParseFailure(s"Lone surrogate: $hex")
                sb.appendCodePoint(cp): Unit
            case other =>
              throw new ParseFailure(s"Unknown escape: \\$other")
        else
          sb.append(peek): Unit
          i += 1
      expect(q)
      sb.toString
    end readQuoted

    private def parseHex(hex: String): Int =
      try Integer.parseInt(hex, 16)
      catch case _: NumberFormatException => throw new ParseFailure(s"Invalid hex escape: $hex")

    private def readValue(): SurrealValue =
      skipWs()
      if eof
      then throw new ParseFailure("Unexpected end of record id")
      peek match
        case '"' | '\'' => SurrealValue.Str(readQuoted(peek))
        case '['        => SurrealValue.Arr(readArrayElements())
        case '{'        => SurrealValue.Obj(readObjectFields())
        case _          => readKey().toSurrealValue

    private def readArrayElements(): Vector[SurrealValue] =
      expect('[')
      val bld = Vector.newBuilder[SurrealValue]
      skipWs()
      while !eof && peek != ']' do
        bld += readValue()
        skipWs()
        if !eof && peek == ',' then
          i += 1
          skipWs()
      expect(']')
      bld.result()

    private def readObjectFields(): Vector[(String, SurrealValue)] =
      expect('{')
      val bld = Vector.newBuilder[(String, SurrealValue)]
      skipWs()
      while !eof && peek != '}' do
        val k =
          if peek == '"' || peek == '\''
          then readQuoted(peek)
          else
            val st = i
            while !eof && peek != ':' && !peek.isWhitespace do i += 1
            s.substring(st, i)
        skipWs()
        expect(':')
        skipWs()
        val v = readValue()
        bld += (k -> v)
        skipWs()
        if !eof && peek == ',' then
          i += 1
          skipWs()
      expect('}')
      bld.result()
  end Parser
