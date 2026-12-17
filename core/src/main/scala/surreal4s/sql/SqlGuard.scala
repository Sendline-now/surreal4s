package surreal4s.sql

private[sql] object SqlGuard:
  def check(text: String, paramOffsets: Array[Int]): Unit =
    var i     = 0
    var found = 0

    def reject(): Nothing =
      throw new IllegalArgumentException("Invalid SQL fragment or parameter placeholder position")

    def skipUntil(delimiter: String, required: Boolean): Unit =
      val end = text.indexOf(delimiter, i)
      if end < 0 && required
      then reject()
      i = if end < 0 then text.length else end + delimiter.length

    while i < text.length do
      val c = text.charAt(i)
      i += 1
      c match
        case '#'                                             =>
          skipUntil("\n", required = false)
        case '-' if i < text.length && text.charAt(i) == '-' =>
          i += 1
          skipUntil("\n", required = false)
        case '/' if i < text.length && text.charAt(i) == '/' =>
          i += 1
          skipUntil("\n", required = false)
        case '/' if i < text.length && text.charAt(i) == '*' =>
          i += 1
          skipUntil("*/", required = true)
        case '"' | '\'' | '`'                                =>
          while i < text.length && text.charAt(i) != c do i += (if text.charAt(i) == '\\' then 2 else 1)
          if i >= text.length
          then reject()
          i += 1
        case '⟨'                                             =>
          while i < text.length && text.charAt(i) != '⟩' do i += (if text.charAt(i) == '\\' then 2 else 1)
          if i >= text.length
          then reject()
          i += 1
        case '$'                                             =>
          val start = i - 1
          if found < paramOffsets.length && paramOffsets(found) == start then
            found += 1
            while i < text.length && (text.charAt(i).isLetterOrDigit || text.charAt(i) == '_') do i += 1
          else while i < text.length && (text.charAt(i).isLetterOrDigit || text.charAt(i) == '_') do i += 1
        case _                                               => ()
    end while

    if found != paramOffsets.length
    then reject()
  end check
