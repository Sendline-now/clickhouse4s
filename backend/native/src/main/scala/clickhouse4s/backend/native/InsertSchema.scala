package clickhouse4s.backend.native

import java.util.UUID

import clickhouse4s.{InsertSchema as Schema, Table}
import clickhouse4s.codec.{Bytes, CodecError, DataType, Field}

private object InsertSchema:
  def read[A](socket: NativeSocket, id: UUID, table: Table[A]): Vector[Field] =
    val schema = new Schema(table)
    var next   = Packets.next(socket, id)
    while next.nonEmpty do
      val block                            = next.get
      def column(name: String): Int => Any =
        val index = block.fields.indexWhere(_.name == name)
        if index < 0 || block.fields(index).dataType != DataType.String then throw CodecError(s"Bad DESCRIBE column $name")
        block.columns(index)
      val nameAt                           = column("name")
      val kindAt                           = column("default_type")
      val typeAt                           = column("type")
      var i                                = 0
      while i < block.rows do
        val name = nameAt(i).asInstanceOf[Bytes].utf8
        val kind = kindAt(i).asInstanceOf[Bytes].utf8
        schema.add(name, kind, typeAt(i).asInstanceOf[Bytes].utf8)
        i += 1
      end while
      next = Packets.next(socket, id)
    end while
    schema.result()
  end read
