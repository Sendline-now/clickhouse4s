package clickhouse4s.codec

private[clickhouse4s] object WriteError:
  def at(field: Field, index: Int, error: CodecError): CodecError =
    val hint = field.dataType.logical match
      case DataType.DateTime64(p, _) if error.detail.contains("precision") => s". Use ValueCodec.truncateInstant($p) to truncate explicitly"
      case DataType.DateTime(_) if error.detail.contains("precision")      => ". Use ValueCodec.truncateInstant(0) to truncate explicitly"
      case _                                                               => ""
    CodecError(s"Column ${field.name}, row ${index + 1}: ${error.detail}$hint")
