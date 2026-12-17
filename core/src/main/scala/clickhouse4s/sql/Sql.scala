package clickhouse4s.sql

import scala.quoted.*

import clickhouse4s.{Column, Table}
import clickhouse4s.codec.Parameter

final class Sql private (private val parts: Vector[String | Binding], val unsafe: Boolean):
  def ++(other: Sql): Sql = new Sql(parts ++ other.parts, unsafe || other.unsafe)

  private[clickhouse4s] def render: Statement                            = renderWithTotals(false)
  private[clickhouse4s] def renderWithTotals(totals: Boolean): Statement =
    val text     = new StringBuilder
    val bindings = Vector.newBuilder[String]
    val offsets  = Array.newBuilder[Int]
    var i        = 0
    parts.foreach {
      case literal: String =>
        text.append(literal)
        ()
      case b: Binding      =>
        if i >= 1024 then throw IllegalArgumentException("Too many parameters")
        offsets += text.length
        text.append("{ch4s").append(i).append(':').append(b.tpe).append('}')
        val value = b.value()
        require(value.length <= 1048576, "SQL parameter exceeds 1048576 characters")
        bindings += value
        i += 1
    }
    val result   = text.result()
    SqlGuard.check(result, offsets.result(), unsafe, totals)
    new Statement(result, bindings.result(), totals)

object Sql:
  val empty: Sql                                      = new Sql(Vector.empty, false)
  def unsafeRaw(text: String): Sql                    = new Sql(Vector(text), true)
  def join(parts: Iterable[Sql], delimiter: Sql): Sql = parts.reduceOption(_ ++ delimiter ++ _).getOrElse(empty)
  def and(head: Sql, tail: Sql*): Sql                 =
    join((head +: tail).map(p => literal("(") ++ p ++ literal(")")), literal(" AND "))

  def or(head: Sql, tail: Sql*): Sql =
    join((head +: tail).map(p => literal("(") ++ p ++ literal(")")), literal(" OR "))

  private def literal(value: String): Sql                  = new Sql(Vector(value), false)
  private[clickhouse4s] def identifier(value: String): Sql = new Sql(Vector(new Binding("Identifier", () => Identifier.checked(value))), false)
  def parameter[A](value: A)(using p: Parameter[A]): Sql   = new Sql(Vector(new Binding(p.dataType.sql, () => p.wire(value))), false)

  @scala.annotation.publicInBinary
  private[sql] def interpolate(context: StringContext, args: Seq[Sql]): Sql =
    val result = Vector.newBuilder[String | Binding]
    val iter   = context.parts.iterator
    result += iter.next()
    args.foreach { arg =>
      result ++= arg.parts
      result += iter.next()
    }
    new Sql(result.result(), args.exists(_.unsafe))

  def build(context: Expr[StringContext], args: Expr[Seq[Any]])(using Quotes): Expr[Sql] =
    context match
      case '{ StringContext(${ Varargs(parts) }*) } => parts.foreach(_.valueOrAbort)
      case _                                        => quotes.reflect.report.errorAndAbort("Expected a literal SQL string")
    val params = args match
      case Varargs(values) =>
        values.map {
          case '{ $s: Sql }           => s
          case '{ $t: Table[a] }      => '{ $t.name.sql }
          case '{ $c: Column[a, b] }  => '{ $c.sql }
          case '{ $n: QualifiedName } => '{ $n.sql }
          case '{ $n: Identifier }    => '{ $n.sql }
          case '{ $value: a }         =>
            quotes.reflect.TypeRepr.of[a].widen.asType match
              case '[t] =>
                Expr.summon[Parameter[t]] match
                  case Some(p) => '{ Sql.parameter[t](${ value.asExprOf[t] })(using $p) }
                  case None    => quotes.reflect.report.errorAndAbort(s"Missing Parameter[${Type.show[t]}]", value)
        }
      case _               => quotes.reflect.report.errorAndAbort("Expected SQL arguments")
    '{ Sql.interpolate($context, ${ Expr.ofSeq(params) }) }
  end build

extension (inline context: StringContext) inline def sql(inline args: Any*): Sql = ${ Sql.build('context, 'args) }

private final class Binding(val tpe: String, val value: () => String)
private[clickhouse4s] final class Statement(val text: String, val parameters: Vector[String], val totals: Boolean):
  def this(text: String, parameters: Vector[String]) = this(text, parameters, false)

final class Identifier private (val value: String):
  def sql: Sql                             = Sql.identifier(value)
  private[clickhouse4s] def quoted: String = "\"" + Identifier.checked(value).replace("\\", "\\\\").replace("\"", "\\\"") + "\""

object Identifier:
  def of(value: String): Identifier               = new Identifier(value)
  private[sql] def checked(value: String): String =
    if value.isEmpty || value.exists(_.isControl) || !java.nio.charset.StandardCharsets.UTF_8.newEncoder().canEncode(value)
    then throw IllegalArgumentException("Invalid identifier")
    value

final class QualifiedName private (parts: Vector[Identifier]):
  def sql: Sql                             = Sql.join(parts.map(_.sql), Sql.interpolate(StringContext("."), Nil))
  private[clickhouse4s] def quoted: String = parts.map(_.quoted).mkString(".")

object QualifiedName:
  def of(first: String, rest: String*): QualifiedName = new QualifiedName((first +: rest).map(Identifier.of).toVector)
