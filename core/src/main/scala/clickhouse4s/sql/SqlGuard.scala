package clickhouse4s.sql

private object SqlGuard:
  def check(text: String, offsets: Array[Int], unsafe: Boolean): Unit =
    var initial                                          = true
    var afterWith                                        = false
    var i                                                = 0
    var found                                            = 0
    def reject(): Nothing                                = throw IllegalArgumentException("Invalid SQL fragment or parameter position")
    def skip(delimiter: String, required: Boolean): Unit =
      val end = text.indexOf(delimiter, i)
      if end < 0 && required then reject()
      i = if end < 0 then text.length else end + delimiter.length
    while i < text.length do
      val c = text(i)
      i += 1
      c match
        case letter if letter.isLetter || letter == '_' =>
          val start = i - 1
          while i < text.length && (text(i).isLetterOrDigit || text(i) == '_') do i += 1
          if initial && i - start == 3 && (text.regionMatches(true, start, "USE", 0, 3) || text.regionMatches(true, start, "SET", 0, 3))
          then throw clickhouse4s.ProtocolError("Session commands USE and SET are unsupported")
          if unsafe then return
          initial = false
          if afterWith && i - start == 6 && text.regionMatches(true, start, "TOTALS", 0, 6)
          then throw clickhouse4s.ProtocolError("WITH TOTALS requires a side result API")
          afterWith = i - start == 4 && text.regionMatches(true, start, "WITH", 0, 4)
        case ';'                                        => reject()
        case '#'                                        => skip("\n", false)
        case '-' if text.startsWith("-", i)             => skip("\n", false)
        case '/' if text.startsWith("*", i)             =>
          i += 1
          skip("*/", true)
        case '"' | '\'' | '`'                           =>
          while i < text.length && text(i) != c do i += (if text(i) == '\\' then 2 else 1)
          if i >= text.length then reject()
          i += 1
        case '$'                                        =>
          val start = i - 1
          while i < text.length && (text(i).isLetterOrDigit || text(i) == '_') do i += 1
          if i < text.length && text(i) == '$'
          then
            i += 1
            skip(text.substring(start, i), true)
        case '{'                                        =>
          if found >= offsets.length || offsets(found) != i - 1 then reject()
          found += 1
          skip("}", true)
        case _                                          => ()
    end while
    if !unsafe && offsets.length != found then reject()
  end check
