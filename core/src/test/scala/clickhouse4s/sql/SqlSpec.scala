package clickhouse4s.sql

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import clickhouse4s.codec.RowEncoder
import clickhouse4s.{FieldNaming, Table}

private final case class Record(siteId: String, userURL: String) derives RowEncoder

final class SqlSpec extends AnyWordSpec, Matchers:
  "sql" should {
    "bind comparisons, alternatives and ranges without interpolating values into SQL" in {
      val url   = Table[Record]("records").column(_.userURL)
      val bound = Sql.or(url > "a", url >= "b", url < "c", url <= "d", url.notEqualTo("x"), url.between("e", "f"), url.in(Seq("g", "h"))).render
      bound.text should include(" OR ")
      bound.text should include(" BETWEEN ")
      bound.text should include(" IN ")
      bound.parameters.count(_ == "userURL") shouldBe 7
      bound.parameters.last should include("'g'")
    }

    "keep unsafe settings out of authentication and protocol controls" in {
      import clickhouse4s.QueryOptions
      List("param_x", "async_insert", "query_id", "user", "session_id", "wait_end_of_query", "http_write_exception_in_output_format", "bad&key").foreach { key =>
        an[IllegalArgumentException] should be thrownBy QueryOptions(unsafeSettings = Map(key -> "1")).wireSettings
      }
      val error = clickhouse4s.ServerError(None, 386, "private")
      error.getMessage should include("NO_COMMON_TYPE")
      error.getMessage should not include "private"
      error.isTransient shouldBe false
      clickhouse4s.ServerError(None, 252, "").isTransient shouldBe true
    }
    "allow a CTE called totals while rejecting the totals clause" in {
      sql"WITH totals AS (SELECT 1 AS x) SELECT x FROM totals".render.text should include("totals AS")
      sql"with /* a */ TotAls /* b */ as (SELECT 1) SELECT * FROM totals".render.text should include("TotAls")
      a[clickhouse4s.ProtocolError] should be thrownBy sql"SELECT x FROM t GROUP BY x WITH TOTALS ORDER BY x".render
    }

    "check the same encoded parameter limit before either transport starts" in {
      val fitting   = "x" * 1048576
      val oversized = fitting + "y"
      sql"SELECT $fitting".render.parameters.head shouldBe fitting
      intercept[IllegalArgumentException](sql"SELECT $oversized".render).getMessage should include("1048576")
      val escaped   = "\n" * 524289
      an[IllegalArgumentException] should be thrownBy sql"SELECT $escaped".render
    }

    "accept explicit HTTP cancellation settings without allowing a readonly downgrade to zero" in {
      val key     = "cancel_http_readonly_queries_on_client_close"
      val options = clickhouse4s.QueryOptions(settings = Map("readonly" -> "2", key -> "1"))
      options.wireSettings.toMap shouldBe options.settings
      an[IllegalArgumentException] should be thrownBy options.copy(settings = Map("readonly" -> "0")).wireSettings
      an[IllegalArgumentException] should be thrownBy options.copy(settings = Map(key -> "0")).wireSettings
    }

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
