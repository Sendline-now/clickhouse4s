package clickhouse4s.codec.native

import java.util.UUID
import java.time.LocalDate
import java.io.{ByteArrayInputStream, EOFException}

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import clickhouse4s.codec.*

private final case class Raw(agent: Bytes) derives RowEncoder
private final case class Level(level: Double) derives RowEncoder
private final case class Row(id: UUID, day: LocalDate, labels: Vector[Option[String]], alias: Option[String]) derives RowCodec

final class BlockSpec extends AnyWordSpec, Matchers:
  private def read(bytes: Array[Byte]): Block = Block.read(new BinaryInput(new ByteArrayInputStream(bytes), BlockLimits().maxBytes))

  "Native blocks" should {
    "round trip a binary String without accepting malformed UTF-8 as text" in {
      val payload                                    = Bytes(Array[Byte](-1, 0, 65))
      val out                                        = new BinaryOutput(1024)
      Block.write(out, Vector(Field("agent", DataType.String)), summon[RowEncoder[Raw]], Vector(Raw(payload)))
      val block                                      = read(out.toByteArray)
      def decode[A](using decoder: RowDecoder[A]): A = decoder.bind(block.fields, identity).at(block.columns, 0)
      decode[Bytes] shouldBe payload
      intercept[CodecError](decode[String]).getMessage should include("agent")
      locally {
        given ValueCodec[String] = ValueCodec.replacingUtf8
        decode[String] shouldBe "\uFFFD\u0000A"
      }
    }
    "preserve nested values and dictionary keys across width changes" in {
      val codec      = summon[RowCodec[Row]]
      val fields     = codec.fields.updated(3, Field("alias", DataType.parse("LowCardinality(Nullable(String))")))
      val rows       = Vector.tabulate(300) { i =>
        Row(new UUID(i.toLong, -1L), LocalDate.EPOCH.plusDays(i.toLong), Vector(None, Some("😀")), if i == 0 then None else Some(i.toString))
      }
      val out        = new BinaryOutput(100000)
      Block.write(out, fields, codec, rows)
      val block      = read(out.toByteArray)
      val projection = codec.bind(block.fields, identity)
      Vector.tabulate(block.rows)(i => projection.at(block.columns, i)) shouldBe rows
      an[EOFException] should be thrownBy read(out.toByteArray.dropRight(1))
    }

    "keep a negative zero apart from zero in a dictionary" in {
      val fields = Vector(Field("level", DataType.parse("LowCardinality(Float64)")))
      val out    = new BinaryOutput(1024)
      Block.write(out, fields, summon[RowEncoder[Level]], Vector(Level(0.0), Level(-0.0), Level(1.5), Level(-0.0)))
      val block  = read(out.toByteArray)
      Vector.tabulate(block.rows)(i => 1 / block.columns(0)(i).asInstanceOf[Double]) shouldBe
        Vector(Double.PositiveInfinity, Double.NegativeInfinity, 1 / 1.5, Double.NegativeInfinity)
    }

    "admit a 65-column default block by byte size and enforce custom limits" in {
      val rows  = 65409
      val out   = new BinaryOutput(5000000)
      Block.header(out, 65, rows)
      val zeros = new Array[Byte](rows)
      (0 until 65).foreach { i =>
        out.string(s"c$i")
        out.string("UInt8")
        out.byte(0)
        out.write(zeros)
      }
      val bytes = out.toByteArray
      val block = read(bytes)
      block.rows shouldBe rows
      block.columns.last(rows - 1) shouldBe 0.toShort
      def input = new BinaryInput(new ByteArrayInputStream(bytes), bytes.length)
      a[CodecError] should be thrownBy Block.read(input, BlockLimits(maxRows = rows - 1))
      a[CodecError] should be thrownBy Block.read(input, BlockLimits(maxDecodedBytes = 4096))
    }

    "write every decimal width without truncation" in {
      val out    = new BinaryOutput(256)
      val values = Vector(9 -> "-134.56", 18 -> "523456789123.40", 38 -> "-123456789123456789123456789.01", 76 -> "-9876543210987654321098765432109876543210.02")
      values.foreach { (precision, value) => Numbers.write(out, BigDecimal(value), precision, 2) }
      out.sizeInBytes shouldBe 60
      val in     = new BinaryInput(new ByteArrayInputStream(out.toByteArray), 60)
      values.foreach { (precision, value) => Numbers.decimal(in, precision, 2) shouldBe BigDecimal(value) }
      a[CodecError] should be thrownBy Numbers.write(out, BigDecimal("999.99"), 4, 2)
      a[CodecError] should be thrownBy Numbers.write(out, BigDecimal("1.011"), 5, 2)
    }

    "enforce counts and reject invalid offsets before allocating the nested vector" in {
      val out  = new BinaryOutput(256)
      Block.header(out, 1, 2)
      out.string("numbers")
      out.string("Array(Int32)")
      out.byte(0)
      out.long(3)
      out.long(2)
      a[CodecError] should be thrownBy read(out.toByteArray)
      val huge = new BinaryOutput(256)
      Block.header(huge, 1, Int.MaxValue)
      a[CodecError] should be thrownBy read(huge.toByteArray)
    }

    "reject noncanonical null flags and unknown serialization" in {
      List((0, 2), (1, 0)).foreach { (flag, nullByte) =>
        val out = new BinaryOutput(256)
        Block.header(out, 1, 1)
        out.string("field")
        out.string("Nullable(Int8)")
        out.byte(flag)
        out.byte(nullByte)
        out.byte(1)
        a[CodecError] should be thrownBy read(out.toByteArray)
      }
    }
  }
