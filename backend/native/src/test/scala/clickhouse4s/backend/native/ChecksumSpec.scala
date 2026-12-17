package clickhouse4s.backend.native

import com.clickhouse.data.ClickHouseCityHash
import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

final class ChecksumSpec extends AnyWordSpec, Matchers:
  "Native checksum" should {
    "match ClickHouse across block and tail boundaries" in {
      val data = new Array[Byte](1048600)
      new java.util.Random(42L).nextBytes(data)
      ((0 to 1024) ++ Seq(8191, 65536, 1048576, data.length)).foreach { n =>
        withClue(s"Length $n ") {
          CityHash.checksum(data, n) shouldBe ClickHouseCityHash.cityHash128(data, 0, n)
        }
      }
    }
  }
