package clickhouse4s.backend.native

import java.io.IOException
import java.security.KeyStore
import java.nio.file.{Files, Path}
import java.security.cert.X509Certificate
import java.util.concurrent.{CompletableFuture, TimeUnit}
import java.net.{InetAddress, ServerSocket, SocketException}
import javax.net.ssl.{KeyManagerFactory, SSLContext, SSLException, SSLSocket}

import scala.util.Using
import scala.concurrent.duration.*

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import clickhouse4s.codec.{BinaryInput, BinaryOutput}

final class TlsSpec extends AnyWordSpec, Matchers:
  "Native TLS" should {
    "verify the trust chain and host before sending the password" in {
      val ks      = keyStore()
      val km      = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm)
      km.init(ks, "test-secret".toCharArray)
      val context = SSLContext.getInstance("TLS")
      context.init(km.getKeyManagers, null, null)
      val cert    = ks.getCertificate("local").asInstanceOf[X509Certificate]
      Using.resource(context.getServerSocketFactory.createServerSocket(0, 3, InetAddress.getByName("127.0.0.1"))) { listener =>
        listener.setSoTimeout(10000)
        val valid                                =
          NativeSettings("localhost", listener.getLocalPort, password = clickhouse4s.Secret("test-password"), trustedCertificate = Some(cert), timeout = 5.seconds)
        val task                                 = CompletableFuture.runAsync { () =>
          rejectHandshake(listener)
          rejectHandshake(listener)
          Using.resource(listener.accept()) { socket =>
            socket.setSoTimeout(5000)
            val in  = new BinaryInput(socket.getInputStream, 65536)
            val out = new BinaryOutput(65536)
            in.unsigned() shouldBe 0L
            in.string()
            in.unsigned()
            in.unsigned()
            in.unsigned()
            in.string()
            in.string()
            in.string() shouldBe "test-password"
            out.unsigned(0)
            out.string("ClickHouse")
            out.unsigned(26)
            out.unsigned(8)
            out.unsigned(54460)
            out.string("UTC")
            out.string("peer")
            out.unsigned(1)
            out.writeTo(socket.getOutputStream)
            in.string() shouldBe ""
            in.unsigned() shouldBe 4L
            socket.getOutputStream.write(4)
          }
        }
        def ping(settings: NativeSettings): Unit =
          try
            Using.resource(Native(settings).open()) { pool =>
              Using.resource(pool.session())(_.ping(5.seconds))
            }
          finally
            if task.isCompletedExceptionally
            then
              val _ = task.get()
        an[IOException] should be thrownBy ping(valid.copy(trustedCertificate = None))
        an[IOException] should be thrownBy ping(valid.copy(host = "127.0.0.1"))
        ping(valid)
        task.get(10, TimeUnit.SECONDS)
        valid.toString should not include "test-password"
        valid.copy().productIterator.mkString should not include "test-password"
      }
    }
  }

  private def rejectHandshake(listener: ServerSocket): Unit =
    Using.resource(listener.accept()) { socket =>
      socket.setSoTimeout(5000)
      try
        socket.asInstanceOf[SSLSocket].startHandshake()
        socket.getInputStream.read() shouldBe -1
        ()
      catch case _: SSLException | _: SocketException | _: java.io.EOFException => ()
    }

  private def keyStore(): KeyStore =
    val dir  = Files.createTempDirectory("clickhouse4s-tls")
    val path = dir.resolve("test.p12")
    try
      val suffix  = if java.io.File.separatorChar == '\\' then ".exe" else ""
      val keytool = Path.of(sys.props("java.home"), "bin", "keytool" + suffix)
      val process = new ProcessBuilder(
        keytool.toString,
        "-genkeypair",
        "-alias",
        "local",
        "-dname",
        "CN=localhost",
        "-ext",
        "SAN=dns:localhost",
        "-keyalg",
        "EC",
        "-keystore",
        path.toString,
        "-storetype",
        "PKCS12",
        "-storepass",
        "test-secret",
        "-validity",
        "1"
      ).redirectErrorStream(true).start()
      if !process.waitFor(20, TimeUnit.SECONDS)
      then
        process.destroyForcibly()
        fail("Timed out creating the test certificate")
      process.exitValue() shouldBe 0
      KeyStore.getInstance(path.toFile, "test-secret".toCharArray)
    finally
      Files.deleteIfExists(path)
      Files.delete(dir)
  end keyStore
