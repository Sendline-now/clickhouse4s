package clickhouse4s.codec

import java.util.Arrays
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets.UTF_8

import scala.compiletime.asMatchable

final class Bytes private[clickhouse4s] (private[clickhouse4s] val data: Array[Byte]):
  def utf8: String                         =
    val text = utf8Replacing
    if text.indexOf('\uFFFD') >= 0
    then
      val _ = UTF_8.newDecoder().decode(ByteBuffer.wrap(data))
    text
  def utf8Replacing: String                = new String(data, UTF_8)
  def length: Int                          = data.length
  def toArray: Array[Byte]                 = data.clone()
  override def equals(other: Any): Boolean = other.asMatchable match
    case that: Bytes => Arrays.equals(data, that.data)
    case _           => false
  override def hashCode(): Int             = Arrays.hashCode(data)

object Bytes:
  def apply(data: Array[Byte]): Bytes = new Bytes(data.clone())

final case class MapEntries[K, V](entries: Vector[(K, V)])
