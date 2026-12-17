package clickhouse4s

final class Secret private (private[clickhouse4s] val value: String):
  override def toString: String = "<redacted>"

object Secret:
  val empty: Secret                = new Secret("")
  def apply(value: String): Secret = new Secret(value)
