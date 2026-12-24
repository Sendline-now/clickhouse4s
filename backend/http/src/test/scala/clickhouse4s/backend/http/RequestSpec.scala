package clickhouse4s.backend.http

import java.net.URI
import java.util.UUID
import java.io.ByteArrayInputStream
import java.util.zip.GZIPInputStream

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import clickhouse4s.sql.Statement
import clickhouse4s.codec.BinaryOutput

final class RequestSpec extends AnyWordSpec, Matchers:
  private val settings = HttpSettings(URI.create("http://localhost:8123"), allowPlaintext = true)
  private val rows     = Array.tabulate[Byte](1000)(i => (i % 7).toByte)

  private def insert(compression: HttpCompression): HttpRequest =
    val out = new BinaryOutput(1 << 20, initial = 4096)
    out.raw(rows)
    Request(settings.copy(compression = compression), UUID.randomUUID(), new Statement("", Vector.empty), Vector.empty, read = false, insert = Some(out))

  "An insert request" should {
    "carry the rows and not the unused end of the buffer they were written into" in {
      val request = insert(HttpCompression.Off)
      request.length shouldBe rows.length
      request.content.length should be > rows.length
      request.body.toArray shouldBe rows
      request.toString shouldBe "HttpRequest(POST, 1000 bytes)"
    }

    "compress the rows alone" in {
      val request = insert(HttpCompression.Gzip)
      request.length should be < rows.length
      request.body.length shouldBe request.length
      new GZIPInputStream(new ByteArrayInputStream(request.content, 0, request.length)).readAllBytes() shouldBe rows
      request.headers should contain("Content-Encoding" -> "gzip")
    }
  }

  "A query request" should {
    "have a body of exactly the statement" in {
      val request = Request(settings, UUID.randomUUID(), new Statement("SELECT 1", Vector.empty), Vector.empty, read = true)
      request.length shouldBe 8
      request.content.length shouldBe 8
      new String(request.body.toArray, "UTF-8") shouldBe "SELECT 1"
    }
  }
