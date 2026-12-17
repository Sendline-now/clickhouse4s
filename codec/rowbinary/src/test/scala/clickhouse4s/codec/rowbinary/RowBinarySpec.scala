package clickhouse4s.codec.rowbinary

import java.io.{ByteArrayInputStream, EOFException}

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import clickhouse4s.codec.*

private final case class Raw(agent: Bytes) derives RowEncoder
private final case class Record(name: String, score: Option[Int], values: Vector[(String, UInt16)]) derives RowCodec

final class RowBinarySpec extends AnyWordSpec, Matchers:
  private val codec  = summon[RowCodec[Record]]
  private val rows   = Vector(Record("α", None, Vector.empty), Record("β", Some(-1), Vector("x" -> UInt16(65535))))
  private val fields = codec.fields.updated(0, Field("name", DataType.LowCardinality(DataType.String)))

  private def bytes(): Array[Byte] =
    val out = new BinaryOutput(4096)
    RowBinary.write(out, fields, codec, rows)
    out.toByteArray

  private def source(data: Array[Byte]): RowBinary =
    val input = new ByteArrayInputStream(data):
      override def read(b: Array[Byte], off: Int, length: Int): Int = super.read(b, off, math.min(1, length))
    new RowBinary(input, RowLimits())

  "RowBinaryWithNamesAndTypes" should {
    "preserve arbitrary bytes and give text errors a column name" in {
      val payload                                    = Bytes(Array[Byte](-1, 0, 65))
      val out                                        = new BinaryOutput(1024)
      RowBinary.write(out, Vector(Field("agent", DataType.String)), summon[RowEncoder[Raw]], Vector(Raw(payload)))
      def decode[A](using decoder: RowDecoder[A]): A =
        val data = source(out.toByteArray)
        data.read(decoder.bind(data.fields, identity))
      decode[Bytes] shouldBe payload
      intercept[CodecError](decode[String]).getMessage should include("agent")
      locally {
        given ValueCodec[String] = ValueCodec.replacingUtf8
        decode[String] shouldBe "\uFFFD\u0000A"
      }
    }
    "decode fragmented rows, nullable cells and nested tuples through the same bindings" in {
      val result     = source(bytes())
      result.fields shouldBe fields
      val projection = codec.bind(result.fields, identity)
      result.hasNext shouldBe true
      result.hasNext shouldBe true
      result.read(projection) shouldBe rows.head
      result.read(projection) shouldBe rows.last
      result.hasNext shouldBe false
    }

    "distinguish clean EOF from an incomplete last field" in {
      val result     = source(bytes().dropRight(1))
      val projection = codec.bind(result.fields, identity)
      result.read(projection) shouldBe rows.head
      result.hasNext shouldBe true
      an[EOFException] should be thrownBy result.read(projection)
    }

    "write a null without a nested default and keep names before types" in {
      val out = new BinaryOutput(2048)
      RowBinary.write(out, fields, codec, rows.take(1))
      val in  = new BinaryInput(new ByteArrayInputStream(out.toByteArray), 2048)
      in.unsigned() shouldBe 3L
      Vector.fill(3)(in.string()) shouldBe fields.map(_.name)
      Vector.fill(3)(in.string()) shouldBe fields.map(_.dataType.sql)
      in.string() shouldBe "α"
      in.byte() shouldBe 1
      in.unsigned() shouldBe 0L
      in.hasData shouldBe false
    }
  }
