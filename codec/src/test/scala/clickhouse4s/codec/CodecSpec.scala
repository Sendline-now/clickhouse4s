package clickhouse4s.codec

import java.io.{ByteArrayInputStream, EOFException}

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

private final case class Pair(id: UInt64, value: Option[String]) derives RowCodec

private final case class WideRow(
    field0: Int,
    field1: Int,
    field2: Int,
    field3: Int,
    field4: Int,
    field5: Int,
    field6: Int,
    field7: Int,
    field8: Int,
    field9: Int,
    field10: Int,
    field11: Int,
    field12: Int,
    field13: Int,
    field14: Int,
    field15: Int,
    field16: Int,
    field17: Int,
    field18: Int,
    field19: Int,
    field20: Int,
    field21: Int,
    field22: Int,
    field23: Int,
    field24: Int,
    field25: Int,
    field26: Int,
    field27: Int,
    field28: Int,
    field29: Int,
    field30: Int,
    field31: Int,
    field32: Int,
    field33: Int,
    field34: Int,
    field35: Int,
    field36: Int,
    field37: Int,
    field38: Int,
    field39: Int,
    field40: Int,
    field41: Int,
    field42: Int,
    field43: Int,
    field44: Int,
    field45: Int,
    field46: Int,
    field47: Int,
    field48: Int,
    field49: Int,
    field50: Int,
    field51: Int,
    field52: Int,
    field53: Int,
    field54: Int,
    field55: Int,
    field56: Int,
    field57: Int,
    field58: Int,
    field59: Int,
    field60: Int,
    field61: Int,
    field62: Int,
    field63: Int,
    field64: Int,
    field65: Int,
    field66: Int,
    field67: Int,
    field68: Int,
    field69: Int,
    field70: Int,
    field71: Int,
    field72: Int,
    field73: Int,
    field74: Int,
    field75: Int,
    field76: Int,
    field77: Int,
    field78: Int,
    field79: Int,
    field80: Int,
    field81: Int,
    field82: Int,
    field83: Int,
    field84: Int,
    field85: Int,
    field86: Int,
    field87: Int,
    field88: Int,
    field89: Int,
    field90: Int,
    field91: Int,
    field92: Int,
    field93: Int,
    field94: Int,
    field95: Int,
    field96: Int,
    field97: Int,
    field98: Int,
    field99: Int
) derives RowCodec

final class CodecSpec extends AnyWordSpec, Matchers:
  "RowCodec" should {
    "bind named tuples by label and position inside Nested" in {
      val codec  = summon[ValueCodec[Vector[(x: Int, y: String)]]]
      DataType.parse("Nested(x Int32, y String)").accepts(codec.dataType) shouldBe true
      DataType.parse("Nested(z Int32, y String)").accepts(codec.dataType) shouldBe false
      val rows   = Vector((x = 1, y = "abc"))
      codec.decode(codec.encode(rows)) shouldBe rows
      val quoted = "Tuple(`first, name` String, pair Tuple(id Int32, t Time64(3)))"
      DataType.parse(quoted).sql shouldBe quoted
      a[CodecError] should be thrownBy DataType.parse("Tuple(x Int32, x Int32)")
      a[CodecError] should be thrownBy DataType.parse("Nested(String)")
    }

    "reject durations outside Time precision or range" in {
      import java.time.Duration
      Numbers.timeTicks(Duration.ofMillis(-1), 3) shouldBe -1L
      a[CodecError] should be thrownBy Numbers.timeTicks(Duration.ofMillis(-1), 0)
      a[CodecError] should be thrownBy Numbers.timeTicks(Duration.ofHours(1000), 9)
      a[CodecError] should be thrownBy DataType.parse("Time64(10)")
    }

    "derive wide tuple codecs and parameters" in {
      type WideTuple = (
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int,
          Int
      )
      summon[ValueCodec[WideTuple]].dataType shouldBe DataType.Tuple(Vector.fill(40)(DataType.Int32))
      summon[Parameter[WideTuple]].dataType shouldBe DataType.Tuple(Vector.fill(40)(DataType.Int32))
    }
    "derive a hundred columns without increasing the compiler inline limit" in {
      val codec   = summon[RowCodec[WideRow]]
      val columns = Array.tabulate[Column](100)(i => _ => i)
      val row     = codec.bind(codec.fields, identity).at(columns, 0)
      row.field99 shouldBe 99
      codec.field(row, 39) shouldBe 39
    }
    "truncate only with an explicit timestamp codec" in {
      val time = java.time.Instant.ofEpochSecond(-1, 987654321)
      ValueCodec.truncateInstant(3).encode(time) shouldBe java.time.Instant.ofEpochSecond(-1, 987000000)
      summon[ValueCodec[java.time.Instant]].encode(time) shouldBe time
    }
    "bind by name and decode without changing the constructor order" in {
      val codec   = summon[RowDecoder[Pair]]
      val plan    = codec.bind(codec.fields.reverse, identity)
      val columns = Array[Column](i => if i == 0 then null else "ok", _ => -1L)
      plan.at(columns, 0).value shouldBe None
      plan.at(columns, 1).value shouldBe Some("ok")
      plan.at(columns, 0).id.toBigInt shouldBe UInt64.maxValue
    }

    "reject missing, duplicate, wrong-width and wrongly nullable fields before reading" in {
      val codec   = summon[RowDecoder[Pair]]
      val fields  = codec.fields
      val invalid = List(
        fields.take(1),
        fields ++ fields,
        Vector.fill(2)(fields.head),
        fields.updated(0, Field("id", DataType.Int64)),
        fields.updated(1, Field("value", DataType.String))
      )
      invalid.foreach { layout =>
        a[CodecError] should be thrownBy codec.bind(layout, identity)
      }
    }

    "require field evidence" in {
      assertDoesNotCompile("case class Missing(obj: Object) derives RowCodec")
    }
  }

  "wide unsigned values" should {
    "keep the high bit across both widths" in {
      val value = (BigInt(1) << 256) - 1
      a[CodecError] should be thrownBy UInt128(value)
      a[CodecError] should be thrownBy UInt256(BigInt(-1))
      val out   = new BinaryOutput(64)
      Scalar.write(out, DataType.UInt128, UInt128(value >> 128))
      Scalar.write(out, DataType.UInt256, UInt256(value))
      val in    = new BinaryInput(new ByteArrayInputStream(out.toByteArray), 64)
      Scalar.read(in, DataType.UInt128, 64) shouldBe (value >> 128)
      Scalar.read(in, DataType.UInt256, 64) shouldBe value
    }
    "support collection parameters and reject nullable arrays" in {
      summon[Parameter[List[Int]]].render(List(1, 2)) shouldBe "[1,2]"
      summon[Parameter[Map[String, Int]]].render(Map("a" -> 1)) shouldBe "{'a':1}"
      assertDoesNotCompile("summon[Parameter[Option[Vector[Int]]]]")
    }
  }

  "UInt64" should {
    "reject overflow in the explicit Long mapping and report domain errors" in {
      ValueCodec.uint64AsLong.decode(Long.MaxValue) shouldBe Long.MaxValue
      a[CodecError] should be thrownBy ValueCodec.uint64AsLong.decode(-1L)
      a[CodecError] should be thrownBy ValueCodec.uint64AsLong.encode(-1L)
      val positive = ValueCodec.intCodec.emap[Int](x => Either.cond(x > 0, x, "Expected positive"))(identity)
      intercept[CodecError](positive.decode(0)).detail shouldBe "Expected positive"
    }
    "check both boundaries and never narrow silently" in {
      UInt64.from(-1).isLeft shouldBe true
      UInt64.from(UInt64.maxValue + 1).isLeft shouldBe true
      UInt64.from(UInt64.maxValue).toOption.get.toLongExact.isLeft shouldBe true
      UInt64(Long.MaxValue).toLongExact shouldBe Right(Long.MaxValue)
    }
  }

  "Parameter" should {
    "quote custom text representations inside arrays and tuples" in {
      final case class Label(value: String)
      List("Enum8('a' = 1, 'b' = 2)", "Enum16('a' = 300)", "FixedString(2)", "Time", "Time64(6)", "DateTime", "DateTime64(3)").foreach { name =>
        given Parameter[Label] = Parameter.custom(DataType.parse(name))(_.value)
        summon[Parameter[Vector[Label]]].render(Vector(Label("a"), Label("b"))) shouldBe "['a','b']"
        summon[Parameter[(Label, Int)]].render((Label("a'b"), 2)) shouldBe "('a\\'b',2)"
      }
    }

    "keep primitive and composite parameter elements consistent in tuples and arrays" in {
      def check[A](value: A, expected: String)(using Parameter[A]): org.scalatest.Assertion =
        summon[Parameter[Vector[A]]].render(Vector(value)) shouldBe s"[$expected]"
        summon[Parameter[(Int, A)]].render((1, value)) shouldBe s"(1,$expected)"
      check(1.toByte, "1")
      check(1.toShort, "1")
      check(1, "1")
      check(1L, "1")
      check(BigInt(1), "1")
      check(UInt8(1), "1")
      check(UInt16(1), "1")
      check(UInt32(1), "1")
      check(UInt64(1), "1")
      check(UInt128(BigInt(1)), "1")
      check(UInt256(BigInt(1)), "1")
      check(true, "true")
      check(1.5f, "1.5")
      check(1.5, "1.5")
      check(BigDecimal("1.5"), "1.500000000000")
      check("a'b", "'a\\'b'")
      check(Bytes(Array[Byte](-1)), "'\\xFF'")
      check(java.time.Duration.ofMillis(-1500), "'-00:00:01.500000000'")
      check(Json("""{"a":1}"""), """'{"a":1}'""")
      check(java.time.LocalDate.EPOCH, "'1970-01-01'")
      check(java.time.Instant.EPOCH, "'1970-01-01 00:00:00.000000000'")
      val uuid                                                                              = java.util.UUID.randomUUID()
      check(uuid, s"'$uuid'")
      val v4                                                                                = java.net.InetAddress.getByName("127.0.0.1").asInstanceOf[java.net.Inet4Address]
      val v6                                                                                = java.net.InetAddress.getByName("::1").asInstanceOf[java.net.Inet6Address]
      check(v4, "'127.0.0.1'")
      check(v6, s"'${v6.getHostAddress}'")
      check(Option.empty[Int], "NULL")
      check(Option("a"), "'a'")
      check(Vector(1), "[1]")
      check(Seq("a"), "['a']")
      check(List(2), "[2]")
      check(Set(3), "[3]")
      check(Map("x" -> 1), "{'x':1}")
      check((1, "b"), "(1,'b')")
    }

    "separate escaped scalar nulls and quoted array elements" in {
      val codec = summon[Parameter[Vector[Option[String]]]]
      codec.render(Vector(Some("a','b"), None, Some("\\N"))) shouldBe "['a\\',\\'b',NULL,'\\\\N']"
      UInt64.from(UInt64.maxValue).toOption.get.decimalString shouldBe "18446744073709551615"
    }

    "refuse rounding when a type is selected explicitly" in {
      a[CodecError] should be thrownBy Parameter.decimal(8, 3).render(BigDecimal("0.0001"))
      a[CodecError] should be thrownBy Parameter.instant(6).render(java.time.Instant.ofEpochSecond(0, 1))
    }
  }

  "BinaryInput" should {
    "bound column metadata independently of ordinary strings and decode it strictly" in {
      val out                        = new BinaryOutput(1100000)
      val name                       = "x" * 1048576
      out.string(name)
      def read(limit: Int = 1100000) = new BinaryInput(new ByteArrayInputStream(out.toByteArray), limit).metadata()
      read() shouldBe name
      a[CodecError] should be thrownBy read(4096)
      out.reset()
      out.unsigned(1048577)
      a[CodecError] should be thrownBy read()
      out.reset()
      out.unsigned(1)
      out.byte(255)
      a[CodecError] should be thrownBy read()
    }

    "distinguish an encoded replacement character from malformed bytes" in {
      val text = "abc\uFFFD😀"
      Bytes(text.getBytes(java.nio.charset.StandardCharsets.UTF_8)).utf8 shouldBe text
      a[java.nio.charset.CharacterCodingException] should be thrownBy Bytes(Array[Byte](-64, -81)).utf8
    }
    "reject malformed Unicode and invalid type metadata" in {
      a[CodecError] should be thrownBy new BinaryOutput(32).string("\ud800")
      a[CodecError] should be thrownBy DataType.parse("Decimal(2, 9)")
      a[CodecError] should be thrownBy DataType.parse("DateTime64(10)")
      a[CodecError] should be thrownBy DataType.parse("Array(" * 33 + "String" + ")" * 33)
    }

    "handle short reads, exact limits, truncation and varint overflow" in {
      val out   = new BinaryOutput(64)
      out.unsigned(-1L)
      out.string("привет")
      val input = new ByteArrayInputStream(out.toByteArray):
        override def read(b: Array[Byte], off: Int, len: Int): Int = super.read(b, off, math.min(len, 1))
      val in    = new BinaryInput(input, out.sizeInBytes)
      in.unsigned() shouldBe -1L
      in.string() shouldBe "привет"
      a[CodecError] should be thrownBy in.byte()
      in.resetLimit()
      an[EOFException] should be thrownBy in.byte()
      a[CodecError] should be thrownBy new BinaryInput(new ByteArrayInputStream(Array.fill[Byte](10)(-1)), 10).unsigned()
    }

    "read whole integers over short reads and after a look ahead, and not past the limit or the end" in {
      val out   = new BinaryOutput(64)
      out.int(-2)
      out.long(Long.MinValue + 7)
      out.int(1)
      val input = new ByteArrayInputStream(out.toByteArray):
        override def read(b: Array[Byte], off: Int, len: Int): Int = super.read(b, off, math.min(len, 3))
      val in    = new BinaryInput(input, 12)
      in.hasData shouldBe true
      in.int() shouldBe -2
      in.hasData shouldBe true
      in.long() shouldBe Long.MinValue + 7
      a[CodecError] should be thrownBy in.int()
      val cut   = new BinaryInput(new ByteArrayInputStream(out.toByteArray.take(14)), 64)
      cut.int() shouldBe -2
      cut.long() shouldBe Long.MinValue + 7
      an[EOFException] should be thrownBy cut.int()
    }
  }
