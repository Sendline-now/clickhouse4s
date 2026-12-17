package clickhouse4s

final case class TraceContext(traceId: String, spanId: String, flags: Int = 1, state: String = ""):
  require(traceId.matches("[0-9a-f]{32}") && traceId.exists(_ != '0'))
  require(spanId.matches("[0-9a-f]{16}") && spanId.exists(_ != '0'))
  require(flags >= 0 && flags <= 255 && state.length <= 512 && state.forall(c => c >= ' ' && c <= '~'))
  private[clickhouse4s] def parent: String = f"00-$traceId-$spanId-$flags%02x"
  override def toString: String            = "TraceContext(<redacted>)"
