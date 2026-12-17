package clickhouse4s.backend.http

import java.util.UUID
import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets.UTF_8

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import clickhouse4s.{ProtocolError, ServerError}

final class CheckedBodySpec extends AnyWordSpec, Matchers:
  private val tag                              = "abcdefghijklmnop"
  private val id                               = UUID.randomUUID()
  private val marker                           = s"\r\n__exception__\r\n$tag\r\n"
  private def input(data: String): CheckedBody = new CheckedBody(new ByteArrayInputStream(data.getBytes(UTF_8)), tag, id)

  "HTTP exception tags" should {
    "stop a batch at a partial row and rewind without pulling the next chunk" in {
      var loads    = 0
      val segments = Iterator(Array[Byte](1, 2, 13), Array[Byte](3, 4))
      val source   = new BodySource(_ => {
        loads += 1
        segments.nextOption().map(clickhouse4s.codec.Bytes.apply)
      })
      val body     = new CheckedBody(source, tag, id)
      body.read() shouldBe 1
      val complete = body.buffered {
        body.read() shouldBe 2
        body.read() shouldBe 13
        ()
      }
      complete shouldBe false
      loads shouldBe 1
      body.readAllBytes().toList shouldBe List[Byte](2, 13, 3, 4)
    }

    "leave an exception for the pull following a valid prefix" in {
      val message = "Code: 395. DB::Exception: failure\n"
      val body    = input("prefix" + marker + message + s"${message.length} $tag\r\n__exception__\r\n")
      new String(body.readNBytes(6), UTF_8) shouldBe "prefix"
      body.buffered { val _ = body.read() } shouldBe false
      intercept[ServerError](body.read()).code shouldBe 395
    }

    "fail after a delivered prefix, even inside a field" in {
      val message = "Code: 252. DB::Exception: сбой\n"
      val body    = input("123" + marker + message + s"${message.getBytes(UTF_8).length} $tag\r\n__exception__\r\n")
      new String(body.readNBytes(3), UTF_8) shouldBe "123"
      val failure = intercept[ServerError](body.readAllBytes())
      failure.queryId shouldBe Some(id)
      failure.code shouldBe 252
      failure.serverName shouldBe "DB::Exception"
      failure.serverMessage shouldBe "сбой"
    }

    "return incomplete prefixes and unrelated tags without changing one byte" in {
      marker.indices.foreach { i =>
        val plain = "x\r" + marker.replace(tag, tag.reverse) + marker.take(i)
        new String(input(plain).readAllBytes(), UTF_8) shouldBe plain
      }
    }

    "reject a malformed envelope" in {
      a[ProtocolError] should be thrownBy input(marker + "Code: 1\n0 " + tag + "\r\n__exception__\r\n").readAllBytes()
      a[ProtocolError] should be thrownBy input(marker + "Code: 1").readAllBytes()
    }
  }
