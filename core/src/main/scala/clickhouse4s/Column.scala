package clickhouse4s

import scala.quoted.*
import scala.util.NotGiven

import clickhouse4s.sql.*
import clickhouse4s.codec.Parameter

final class Column[A, B] private[clickhouse4s] (val identifier: Identifier):
  def sql: Sql                                                                        = identifier.sql
  def equalTo(value: B)(using Parameter[B], NotGiven[B <:< Option[?]]): Sql           = sql"${identifier} = $value"
  def notEqualTo(value: B)(using Parameter[B], NotGiven[B <:< Option[?]]): Sql        = sql"$identifier != $value"
  @scala.annotation.targetName("lessThan")
  def <(value: B)(using Parameter[B], NotGiven[B <:< Option[?]]): Sql                 = sql"$identifier < $value"
  @scala.annotation.targetName("lessThanOrEqual")
  def <=(value: B)(using Parameter[B], NotGiven[B <:< Option[?]]): Sql                = sql"$identifier <= $value"
  @scala.annotation.targetName("greaterThan")
  def >(value: B)(using Parameter[B], NotGiven[B <:< Option[?]]): Sql                 = sql"$identifier > $value"
  @scala.annotation.targetName("greaterThanOrEqual")
  def >=(value: B)(using Parameter[B], NotGiven[B <:< Option[?]]): Sql                = sql"$identifier >= $value"
  def between(lower: B, upper: B)(using Parameter[B], NotGiven[B <:< Option[?]]): Sql = sql"$identifier BETWEEN $lower AND $upper"
  def in(values: Seq[B])(using Parameter[B], NotGiven[B <:< Option[?]]): Sql          = sql"$identifier IN $values"
  def isNull(using B <:< Option[?]): Sql                                              = sql"isNull($identifier)"
  def isNotNull(using B <:< Option[?]): Sql                                           = sql"isNotNull($identifier)"

object Column:
  def select[A: Type, B: Type](table: Expr[Table[A]], f: Expr[A => B])(using Quotes): Expr[Column[A, B]] =
    import quotes.reflect.*

    def invalid(): Nothing = report.errorAndAbort("Expected a direct case class accessor", f)

    def unwrap(tree: Term): Term = tree match
      case Inlined(_, Nil, body) => unwrap(body)
      case Block(Nil, body)      => unwrap(body)
      case Typed(body, _)        => unwrap(body)
      case other                 => other

    unwrap(f.asTerm) match
      case Lambda(List(arg), body) =>
        unwrap(body) match
          case field @ Select(owner, _) if owner.symbol == arg.symbol && (field.tpe.widen =:= TypeRepr.of[B]) =>
            val index = TypeRepr.of[A].typeSymbol.caseFields.indexOf(field.symbol)
            if index < 0 then invalid()
            '{ $table.columnAt[B](${ Expr(index) }) }
          case _                                                                                              => invalid()
      case _                       => invalid()
  end select
