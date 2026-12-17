package clickhouse4s.sql

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import clickhouse4s.codec.RowEncoder
import clickhouse4s.{FieldNaming, Table}

private final case class Record(siteId: String, userURL: String) derives RowEncoder

final class SqlSpec extends AnyWordSpec, Matchers:
  "sql" should {
    "bind domain values with a checked data type and protect reserved settings" in {
      final case class Site(value: String)
      given clickhouse4s.codec.Parameter[Site] = clickhouse4s.codec.Parameter.custom(clickhouse4s.codec.DataType.String)(_.value)
      sql"SELECT ${Site("abc")}".render.parameters shouldBe Vector("abc")
      val options                              = clickhouse4s.QueryOptions(settings = Map("log_comment" -> "private"))
      options.toString should not include "private"
      an[IllegalArgumentException] should be thrownBy options.copy(settings = Map("query_id" -> "wrong")).wireSettings
    }

    "keep session changes out of pooled connections" in {
      a[clickhouse4s.ProtocolError] should be thrownBy Sql.unsafeRaw("/* note */ SET max_threads = 3").render
      a[clickhouse4s.ProtocolError] should be thrownBy sql"/* header */ uSe other".render
      a[clickhouse4s.ProtocolError] should be thrownBy sql"""-- hello
 SET max_threads=4""".render
      sql"SELECT 'USE other' SETTINGS max_threads=4".render.text should include("SETTINGS")
    }
    "number every occurrence across fragments and keep values out of the statement" in {
      val table    = Table[Record]("a.b", "t\"1").withNaming(FieldNaming.snakeCase)
      val value    = "' OR 1=1 --"
      val clause   = sql"site_id = $value"
      val plan     = sql"SELECT * FROM $table WHERE ${Sql.and(clause, clause)}"
      val rendered = plan.render
      rendered.text shouldBe "SELECT * FROM {ch4s0:Identifier}.{ch4s1:Identifier} WHERE (site_id = {ch4s2:String}) AND (site_id = {ch4s3:String})"
      rendered.parameters shouldBe Vector("a.b", "t\"1", value, value)
      table.target shouldBe "\"a.b\".\"t\\\"1\" (\"site_id\", \"user_url\")"
      plan.toString should not include value
    }

    "derive type-safe selectors with the table naming policy" in {
      val table     = Table[Record]("views").withNaming(FieldNaming.snakeCase)
      val column    = table.column(_.siteId)
      val predicate = column.equalTo("abc")
      val statement = sql"SELECT $column FROM $table WHERE $predicate".render
      statement.parameters shouldBe Vector("site_id", "views", "site_id", "abc")
      assertDoesNotCompile("table.column(_.siteId.reverse)")
      assertDoesNotCompile("table.column(_.userURL).equalTo(1)")
      assertDoesNotCompile("column.isNull")
    }

    "reject unsupported side results outside quotes and comments" in {
      a[clickhouse4s.ProtocolError] should be thrownBy sql"SELECT number FROM numbers(1) GROUP BY number WITH /*x*/ TOTALS".render
      sql"SELECT 'WITH TOTALS'".render.text shouldBe "SELECT 'WITH TOTALS'"
    }

    "reject unsupported inputs and dynamic syntax" in {
      assertDoesNotCompile("""sql"SELECT ${new Object()}"""")
      assertDoesNotCompile("""val ctx = StringContext("SELECT 1"); ctx.sql()""")
    }

    "reject swallowed holes, incomplete tokens and reserved placeholders" in {
      val n        = 42
      val pieces   =
        List(sql"SELECT '$n'", sql"SELECT 1 -- $n", sql"SELECT /* $n */ 1", sql"SELECT {ch4s0:Int32}", sql"SELECT {ch4s0:Int32} -- $n", sql"SELECT 1; SELECT 2")
      pieces.foreach { s =>
        an[IllegalArgumentException] should be thrownBy s.render
      }
      val composed = sql"SELECT -- " ++ sql"$n"
      an[IllegalArgumentException] should be thrownBy composed.render
    }

    "validate identifier components on rendering" in {
      val invalid = QualifiedName.of("db", "")
      an[IllegalArgumentException] should be thrownBy sql"SELECT * FROM $invalid".render
    }
  }
