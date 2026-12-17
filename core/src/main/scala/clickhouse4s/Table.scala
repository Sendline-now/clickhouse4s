package clickhouse4s

import clickhouse4s.codec.{Field, RowEncoder}
import clickhouse4s.sql.{Identifier, QualifiedName}

enum FieldNaming:
  case exact, snakeCase

  def apply(name: String): String = this match
    case FieldNaming.exact     => name
    case FieldNaming.snakeCase => name.replaceAll("([A-Z]+)([A-Z][a-z])", "$1_$2").replaceAll("([a-z0-9])([A-Z])", "$1_$2").toLowerCase(java.util.Locale.ROOT)

final class Table[A] private (val name: QualifiedName, val encoder: RowEncoder[A], naming: FieldNaming, private[clickhouse4s] val omissions: Set[String] = Set.empty):
  inline def column[B](inline select: A => B): Column[A, B] = ${ Column.select[A, B]('this, 'select) }

  @scala.annotation.publicInBinary
  private[clickhouse4s] def columnAt[B](index: Int): Column[A, B] =
    require(encoder.directFields, "Column selection requires a directly derived encoder")
    new Column(Identifier.of(fields(index).name))

  def withNaming(style: FieldNaming): Table[A]             = new Table(name, encoder, style, omissions)
  def allowOmitted(first: String, rest: String*): Table[A] = new Table(name, encoder, naming, omissions ++ rest + first)
  private[clickhouse4s] lazy val fields: Vector[Field]     = encoder.fields.map(f => f.copy(name = naming(f.name)))
  private[clickhouse4s] def target: String                 =
    require(fields.nonEmpty && fields.distinctBy(_.name).length == fields.length, "Expected unique insert fields")
    name.quoted + fields.iterator.map(f => Identifier.of(f.name).quoted).mkString(" (", ", ", ")")

  private[clickhouse4s] def accepts(layout: Vector[Field]): Boolean =
    layout.length == fields.length && layout.indices.forall(i => layout(i).name == fields(i).name && layout(i).dataType.accepts(fields(i).dataType))

object Table:
  def apply[A](name: String)(using encoder: RowEncoder[A]): Table[A]                   = new Table(QualifiedName.of(name), encoder, FieldNaming.exact)
  def apply[A](database: String, name: String)(using encoder: RowEncoder[A]): Table[A] = new Table(QualifiedName.of(database, name), encoder, FieldNaming.exact)
