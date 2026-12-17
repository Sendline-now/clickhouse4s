package clickhouse4s.codec

final class AggregateState[S <: String & Singleton] private[codec] (val bytes: Bytes)

private[clickhouse4s] object AggregateState:
  private def invalid(): Nothing = throw CodecError("Unsupported aggregate state layout. Use finalizeAggregation on the server")

  private def numeric(t: DataType): Int = t match
    case DataType.Int8 | DataType.UInt8                      => 1
    case DataType.Int16 | DataType.UInt16                    => 2
    case DataType.Int32 | DataType.UInt32 | DataType.Float32 => 4
    case DataType.Int64 | DataType.UInt64 | DataType.Float64 => 8
    case _                                                   => invalid()

  def read(in: BinaryInput, function: String, args: Vector[DataType], limit: Int): Bytes =
    def fixed(size: Int, prefix: Array[Byte] = Array.emptyByteArray): Bytes =
      if size < 0 || size > limit - prefix.length then throw CodecError("Aggregate state exceeds byte limit")
      in.check(size)
      val bytes = java.util.Arrays.copyOf(prefix, prefix.length + size)
      in.readFully(bytes, prefix.length, size)
      new Bytes(bytes)

    def variable(start: Array[Byte] = Array.emptyByteArray): Bytes =
      val out = new BinaryOutput(limit)
      out.raw(start)
      out.unsigned(in.unsigned())
      new Bytes(out.toByteArray)

    (function, args) match
      case ("count", arguments) if arguments.size <= 1                  => variable()
      case ("sum" | "avg", Vector(t))                                   =>
        val size  = t match
          case DataType.Decimal(p, _) => if p <= 38 then 16 else 32
          case _                      => numeric(t).max(8)
        val total = fixed(size)
        if function == "sum" then total else variable(total.data)
      case ("min" | "max" | "any" | "anyLast", Vector(DataType.String)) =>
        val length = in.int()
        if length < -1 then throw CodecError("Malformed aggregate string")
        val header = java.nio.ByteBuffer.allocate(4).order(java.nio.ByteOrder.LITTLE_ENDIAN).putInt(length)
        fixed(length.max(0), header.array())
      case ("min" | "max" | "any" | "anyLast", Vector(t))               =>
        val size = numeric(t)
        if in.bool() then fixed(size, Array(1.toByte)) else fixed(0, Array(0.toByte))
      case ("uniqExact", Vector(t))                                     =>
        val width = numeric(t)
        val size  = in.count(limit / width)
        val out   = new BinaryOutput(limit)
        out.unsigned(size.toLong)
        fixed(size * width, out.toByteArray)
      case _                                                            => invalid()
  end read
