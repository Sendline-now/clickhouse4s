import sbt.*

object Dependencies {

  object Versions {
    val scala3     = "3.9.0"
    val scala3Next = "3.10.1"

    val catsEffect        = "3.7.2"
    val catsEffectTesting = "1.8.0"
    val fs2               = "3.16.0"

    val bridge4s = "1.0.1"

    val zio = "2.1.28"

    val kyo = "1.0.0-RC7"

    val rapid = "2.10.0"

    val ox = "1.1.3"

    val netty          = "4.2.22.Final"
    val lz4            = "1.17.1"
    val clickhouseJava = "0.11.3"

    val apacheHttpClient = "5.7"
    val http4s           = "0.23.39"
    val sttp             = "4.2.0"

    val hikari    = "7.1.0"
    val crobox    = "2.0.2"
    val sprayJson = "1.3.6"
    val doobie    = "1.0.0-RC14"

    val zstd          = "1.6.0-3"
    val logging4s     = "7.2.1"
    val metrics4s     = "3.0.0"
    val opentelemetry = "1.69.1"

    val scalatest      = "3.2.20"
    val testcontainers = "2.0.5"
  }

  object Bridge4s {
    val core       = "now.sendline" %% "bridge4s-core"        % Versions.bridge4s
    val fs2        = "now.sendline" %% "bridge4s-fs2"         % Versions.bridge4s
    val zioStreams = "now.sendline" %% "bridge4s-zio-streams" % Versions.bridge4s
    val kyo        = "now.sendline" %% "bridge4s-kyo"         % Versions.bridge4s
    val rapid      = "now.sendline" %% "bridge4s-rapid"       % Versions.bridge4s
    val ox         = "now.sendline" %% "bridge4s-ox"          % Versions.bridge4s
  }

  object Cats {
    val catsEffect        = "org.typelevel" %% "cats-effect"                   % Versions.catsEffect
    val fs2Core           = "co.fs2"        %% "fs2-core"                      % Versions.fs2
    val fs2Io             = "co.fs2"        %% "fs2-io"                        % Versions.fs2
    val catsEffectTesting = "org.typelevel" %% "cats-effect-testing-scalatest" % Versions.catsEffectTesting % Test

    val all: Seq[ModuleID] = Seq(Bridge4s.fs2, catsEffect, fs2Core, catsEffectTesting)
  }

  object Zio {
    val zio        = "dev.zio" %% "zio"         % Versions.zio
    val zioStreams = "dev.zio" %% "zio-streams" % Versions.zio

    val all: Seq[ModuleID] = Seq(Bridge4s.zioStreams, zio, zioStreams)
  }

  object Kyo {
    val kyoCore = ("io.getkyo" %% "kyo-core" % Versions.kyo).excludeAll(ExclusionRule("org.openjdk.jmh"))

    val all: Seq[ModuleID] = Seq(Bridge4s.kyo, kyoCore)
  }

  object Rapid {
    val rapidCore = "com.outr" %% "rapid-core" % Versions.rapid
    val rapidTest = "com.outr" %% "rapid-test" % Versions.rapid % Test

    val all: Seq[ModuleID] = Seq(Bridge4s.rapid, rapidCore, rapidTest)
  }

  object Ox {
    val oxCore = "com.softwaremill.ox" %% "core" % Versions.ox

    val all: Seq[ModuleID] = Seq(Bridge4s.ox, oxCore)
  }

  val zstd          = "com.github.luben" % "zstd-jni"          % Versions.zstd
  val zstdScheme    = "com.github.luben" % "zstd-jni"          % VersionScheme.Always
  val logging4s     = "now.sendline"    %% "logging4s-core"    % Versions.logging4s
  val metrics4s     = "now.sendline"    %% "metrics4s-core"    % Versions.metrics4s
  val opentelemetry = "io.opentelemetry" % "opentelemetry-api" % Versions.opentelemetry

  object Metrics4s {
    val testkit = "now.sendline" %% "metrics4s-testkit" % Versions.metrics4s % Test
    val cats    = "now.sendline" %% "metrics4s-cats"    % Versions.metrics4s % Test

    val all: Seq[ModuleID] = Seq(testkit, cats)
  }

  object Native {
    val lz4            = "at.yawk.lz4"     % "lz4-java"        % Versions.lz4
    val clickhouseData = ("com.clickhouse" % "clickhouse-data" % Versions.clickhouseJava)
      .excludeAll(
        ExclusionRule("org.apache.commons", "commons-compress"),
        ExclusionRule("org.apache.commons", "commons-lang3"),
        ExclusionRule("commons-codec", "commons-codec"),
        ExclusionRule("commons-io", "commons-io"),
      )
    val nettyTransport = "io.netty"        % "netty-transport" % Versions.netty
    val nettyHandler   = "io.netty"        % "netty-handler"   % Versions.netty

    val all: Seq[ModuleID] = Seq(lz4, clickhouseData % Test, nettyTransport, nettyHandler)
  }

  object Apache {
    val httpClient = "org.apache.httpcomponents.client5" % "httpclient5" % Versions.apacheHttpClient

    val all: Seq[ModuleID] = Seq(httpClient)
  }

  object Http4s {
    val client      = "org.http4s" %% "http4s-client"       % Versions.http4s
    val emberClient = "org.http4s" %% "http4s-ember-client" % Versions.http4s % Test

    val all: Seq[ModuleID] = Seq(client, emberClient)
  }

  object Sttp {
    val core = "com.softwaremill.sttp.client4" %% "core" % Versions.sttp
    val fs2  = "com.softwaremill.sttp.client4" %% "fs2"  % Versions.sttp

    val all: Seq[ModuleID] = Seq(core, fs2 % Test)
  }

  object Benchmarks {
    val referenceClient = "com.clickhouse"         % "client-v2"       % Versions.clickhouseJava
    val jdbc            = "com.clickhouse"         % "clickhouse-jdbc" % Versions.clickhouseJava
    val hikari          = "com.zaxxer"             % "HikariCP"        % Versions.hikari
    val crobox          = "com.crobox.clickhouse" %% "client"          % Versions.crobox
    val sprayJson       = "io.spray"              %% "spray-json"      % Versions.sprayJson

    val doobieHikari = "org.typelevel" %% "doobie-hikari" % Versions.doobie % Test

    val clients: Seq[ModuleID] = Seq(referenceClient, jdbc, hikari, crobox, sprayJson, doobieHikari)
  }

  object Testing {
    val scalatest      = "org.scalatest"     %% "scalatest"      % Versions.scalatest      % Test
    val testcontainers = "org.testcontainers" % "testcontainers" % Versions.testcontainers % Test

    val all: Seq[ModuleID] = Seq(scalatest)
  }

}
