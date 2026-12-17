package clickhouse4s.backend.http.apache

import java.net.{InetSocketAddress, URI}
import com.sun.net.httpserver.HttpServer
import java.util.concurrent.{CompletableFuture, CountDownLatch, Executors, TimeUnit}

import scala.util.Using

import org.scalatest.wordspec.AnyWordSpec

import clickhouse4s.sql.*
import clickhouse4s.testkit.http.HttpContract
import clickhouse4s.backend.http.{Http, HttpSettings}

final class ApacheSpec extends AnyWordSpec:
  "Apache" should {
    "honor the configured concurrency for a single route" in {
      val workers = Executors.newFixedThreadPool(16)
      val arrived = new CountDownLatch(8)
      val server  = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 8)
      server.setExecutor(workers)
      server.createContext(
        "/",
        exchange =>
          try
            exchange.getRequestBody.readAllBytes()
            arrived.countDown()
            val status = if arrived.await(5, TimeUnit.SECONDS) then 200 else 503
            exchange.sendResponseHeaders(status, -1)
          finally exchange.close()
      )
      server.start()
      try
        val uri      = URI.create(s"http://127.0.0.1:${server.getAddress.getPort}/")
        val settings = HttpSettings(uri, maxConcurrent = 8, allowPlaintext = true)
        Using.resource(Http(settings, Apache.owned()).open()) { pool =>
          val tasks = Array.fill(8)(
            CompletableFuture.runAsync(
              () => {
                val _ = Using.resource(pool.session())(_.execute(sql"OPTIMIZE TABLE events".render))
              },
              workers
            )
          )
          CompletableFuture.allOf(tasks*).get(10, TimeUnit.SECONDS)
          assert(arrived.getCount == 0)
        }
      finally
        server.stop(0)
        val _ = workers.shutdownNow()
    }

    "abort an interrupted wait for response headers" in {
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val server  = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 1)
      server.createContext(
        "/",
        exchange =>
          try
            entered.countDown()
            val _ = release.await(6, TimeUnit.SECONDS)
          finally exchange.close()
      )
      server.start()
      try
        val uri = URI.create(s"http://127.0.0.1:${server.getAddress.getPort}/")
        Using.resource(Http(HttpSettings(uri, allowPlaintext = true), Apache.owned()).open()) { pool =>
          val ended  = new CompletableFuture[Unit]()
          val thread = new Thread(() =>
            try
              val _ = Using.resource(pool.session())(_.execute(sql"OPTIMIZE TABLE events".render))
            catch case _: InterruptedException | _: java.io.IOException => ()
            finally
              val _ = ended.complete(())
          )
          thread.start()
          assert(entered.await(3, TimeUnit.SECONDS))
          thread.interrupt()
          ended.get(2, TimeUnit.SECONDS)
          succeed
        }
      finally
        release.countDown()
        server.stop(0)
    }

    "pass the HTTP exchange contract" in {
      HttpContract.verify(settings => Http(settings, Apache.owned()))
      succeed
    }
  }
