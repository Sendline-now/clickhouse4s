package clickhouse4s

import scala.collection.mutable

import clickhouse4s.codec.{CodecError, DataType, Field}

private[clickhouse4s] final class InsertSchema[A](table: Table[A]):
  private val selected = table.fields.iterator.map(f => f.name -> f).toMap
  private val physical = mutable.Map.empty[String, DataType]
  private val names    = mutable.Set.empty[String]

  def add(name: String, kind: String, typeName: String): Unit =
    if !names.add(name) then throw CodecError(s"Duplicate table column $name")
    val allowed = table.omissions.contains(name)
    kind match
      case "ALIAS" | "MATERIALIZED"     =>
        if allowed || selected.contains(name) then throw CodecError(s"Read-only column $name")
      case "DEFAULT" | "EPHEMERAL" | "" =>
        selected.get(name) match
          case Some(expected) =>
            if allowed then throw CodecError(s"Contradictory omission $name")
            val actual = DataType.parse(typeName)
            if !actual.accepts(expected.dataType) then throw CodecError(s"$name expected ${expected.dataType.sql}, received ${actual.sql}")
            physical(name) = actual
          case None           =>
            if kind.isEmpty && !allowed then throw CodecError(s"Missing required column $name")
            if kind.nonEmpty && allowed then throw CodecError(s"Redundant omission $name")
      case _                            => throw CodecError(s"Unknown default kind for $name")
  end add

  def result(): Vector[Field] =
    if !table.omissions.subsetOf(names.toSet) then throw CodecError("Unknown omitted column")
    table.fields.map(f => Field(f.name, physical.getOrElse(f.name, throw CodecError(s"Unknown column ${f.name}"))))
