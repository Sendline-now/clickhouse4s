import Dependencies.Versions
import com.typesafe.tools.mima.plugin.MimaKeys.mimaPreviousArtifacts

lazy val binaryCompatibleWith = Set("1.0.0")

lazy val sourceLevel = settingKey[String]("Scala source level")

Global / onLoad := {
  require(java.lang.Runtime.version().feature() >= 25, "Building clickhouse4s with Kyo requires JDK 25 or newer. Check JAVA_HOME.")
  (Global / onLoad).value
}

lazy val testJavaHome = sys.env.get("CLICKHOUSE4S_TEST_JAVA_HOME").map(file(_))

lazy val commonSettings = Seq(
  organization             := "now.sendline",
  organizationName         := "Sendline",
  organizationHomepage     := Some(uri("https://oss.sendline.now/")),
  homepage                 := Some(uri("https://oss.sendline.now/clickhouse4s/")),
  description              := "Scala 3 client for ClickHouse over Native TCP and HTTP",
  version                  := "1.1.0",
  versionScheme            := Some("semver-spec"),
  scalaVersion             := Versions.scala3,
  sourceLevel              := "3.9",
  Test / parallelExecution := true,
  exportJars               := false,
  publishMavenStyle        := true,
  Test / publishArtifact   := false,
  Test / fork              := testJavaHome.isDefined,
  Test / javaHome          := testJavaHome.orElse((Test / javaHome).value),
  licenses                 := List(License.Apache2),
  pomIncludeRepository     := { _ => false },
  publishTo                := localStaging.value,
  scmInfo                  := Some(
    ScmInfo(
      uri("https://github.com/sendline-now/clickhouse4s"),
      "git@github.com:sendline-now/clickhouse4s.git",
    )
  ),
  developers               := List(
    Developer(
      "shadowsmind",
      "Alexandr Oshlakov",
      "shadowsmind.dev@gmail.com",
      uri("https://github.com/shadowsmind"),
    )
  ),
  credentials ++= Seq(Path.userHome / ".sbt" / "sonatype_credentials").filter(_.isFile).map(Credentials(_)),
  mimaPreviousArtifacts    := binaryCompatibleWith.map(version => organization.value %% moduleName.value % version),
  libraryDependencies ++= Dependencies.Testing.all,
  scalacOptions ++= Seq(
    "-encoding",
    "UTF-8",
    "-java-output-version",
    "17",
    s"-source:${sourceLevel.value}",
    "-deprecation",
    "-feature",
    "-unchecked",
    "-Xcheck-macros",
    "-Wunused:all",
    "-Wvalue-discard",
    "-WunstableInlineAccessors",
    "-Wshadow:all",
    "-Winfer-union",
    "-Wimplausible-patterns",
    "-Wrecurse-with-default",
  ),
  scalacOptions += "-Wconf:msg=@nowarn annotation does not suppress any warnings:s",
  scalacOptions ++= (if (sourceLevel.value == "future") Nil else Seq("-Werror")),
)

lazy val unpublished = Seq(publish / skip := true, mimaPreviousArtifacts := Set.empty)

lazy val codec = project
  .in(file("codec"))
  .settings(commonSettings)
  .settings(name := "clickhouse4s-codec", libraryDependencies += Dependencies.zstd % Provided)

lazy val codecNative = project
  .in(file("codec/native"))
  .settings(commonSettings)
  .settings(name := "clickhouse4s-codec-native")
  .dependsOn(codec)

lazy val codecRowBinary = project
  .in(file("codec/rowbinary"))
  .settings(commonSettings)
  .settings(name := "clickhouse4s-codec-rowbinary")
  .dependsOn(codec)

lazy val core = project
  .in(file("core"))
  .settings(commonSettings)
  .settings(name := "clickhouse4s-core", libraryDependencies += Dependencies.Bridge4s.core)
  .dependsOn(codec)

lazy val testkit = project
  .in(file("testkit"))
  .settings(commonSettings)
  .settings(name := "clickhouse4s-testkit")
  .dependsOn(core, codecNative)

lazy val native = project
  .in(file("backend/native"))
  .settings(commonSettings)
  .settings(
    name := "clickhouse4s-native",
    libraryDependencies ++= Dependencies.Native.all,
  )
  .dependsOn(core, codecNative, testkit % Test)

lazy val http = project
  .in(file("backend/http"))
  .settings(commonSettings)
  .settings(name := "clickhouse4s-http")
  .dependsOn(core, codecRowBinary, testkit % Test)

lazy val httpTestkit = project
  .in(file("testkit/http"))
  .settings(commonSettings)
  .settings(name := "clickhouse4s-http-testkit")
  .dependsOn(http, testkit)

lazy val httpApache = project
  .in(file("backend/http/apache"))
  .settings(commonSettings)
  .settings(
    name := "clickhouse4s-http-apache",
    libraryDependencies ++= Dependencies.Apache.all,
  )
  .dependsOn(http, httpTestkit % Test)

lazy val httpFs2 = project
  .in(file("backend/http/fs2"))
  .settings(commonSettings)
  .settings(
    name := "clickhouse4s-http-fs2",
    libraryDependencies ++= Seq(Dependencies.Cats.fs2Io, Dependencies.Cats.catsEffectTesting),
  )
  .dependsOn(http)

lazy val http4s = project
  .in(file("backend/http/http4s"))
  .settings(commonSettings)
  .settings(
    name := "clickhouse4s-http4s",
    libraryDependencies ++= Dependencies.Http4s.all :+ Dependencies.Cats.catsEffectTesting,
  )
  .dependsOn(httpFs2, httpTestkit % Test)

lazy val sttp = project
  .in(file("backend/http/sttp"))
  .settings(commonSettings)
  .settings(
    name := "clickhouse4s-sttp",
    libraryDependencies ++= Dependencies.Sttp.all :+ Dependencies.Cats.catsEffectTesting,
  )
  .dependsOn(http, httpTestkit % Test, httpFs2 % Test)

lazy val backend = project
  .in(file("backend"))
  .settings(commonSettings)
  .settings(unpublished)
  .aggregate(native, http, httpFs2, httpApache, http4s, sttp)

lazy val cats = project
  .in(file("runtime/cats"))
  .settings(commonSettings)
  .settings(
    name := "clickhouse4s-cats",
    libraryDependencies ++= Dependencies.Cats.all,
  )
  .dependsOn(core, testkit % Test, native % Test)

lazy val zio = project
  .in(file("runtime/zio"))
  .settings(commonSettings)
  .settings(
    name := "clickhouse4s-zio",
    libraryDependencies ++= Dependencies.Zio.all,
  )
  .dependsOn(core, testkit % Test, native % Test)

lazy val kyo = project
  .in(file("runtime/kyo"))
  .settings(commonSettings)
  .settings(
    name                  := "clickhouse4s-kyo",
    mimaPreviousArtifacts := Set.empty,
    libraryDependencies ++= Dependencies.Kyo.all,
  )
  .dependsOn(core, testkit % Test, native % Test)

lazy val rapid = project
  .in(file("runtime/rapid"))
  .settings(commonSettings)
  .settings(
    name := "clickhouse4s-rapid",
    libraryDependencies ++= Dependencies.Rapid.all,
  )
  .dependsOn(core, testkit % Test, native % Test)

lazy val ox = project
  .in(file("runtime/ox"))
  .settings(commonSettings)
  .settings(
    name                  := "clickhouse4s-ox",
    mimaPreviousArtifacts := Set.empty,
    libraryDependencies ++= Dependencies.Ox.all,
  )
  .dependsOn(core, testkit % Test, native % Test)

lazy val runtime = project
  .in(file("runtime"))
  .settings(commonSettings)
  .settings(unpublished)
  .aggregate(cats, zio, kyo, rapid, ox)

lazy val examples = project
  .in(file("examples"))
  .settings(commonSettings)
  .settings(unpublished)
  .settings(libraryDependencies += Dependencies.Sttp.fs2)
  .dependsOn(native, httpApache, http4s, sttp, cats, zio, kyo, rapid, ox, testkit)

lazy val benchmarks = project
  .in(file("benchmarks"))
  .enablePlugins(JmhPlugin)
  .settings(commonSettings)
  .settings(unpublished)
  .settings(Jmh / dependencyClasspath += Attributed.blank((Compile / packageBin).value))
  .dependsOn(codecNative, codecRowBinary)

lazy val clientBenchmarks = project
  .in(file("benchmarks/client"))
  .enablePlugins(JmhPlugin)
  .settings(commonSettings)
  .settings(unpublished)
  .settings(
    Jmh / dependencyClasspath += Attributed.blank((Compile / packageBin).value),
    Test / fork              := true,
    Test / baseDirectory     := (ThisBuild / baseDirectory).value,
    Test / parallelExecution := false,
    libraryDependencies ++= Dependencies.Benchmarks.clients :+ Dependencies.Testing.testcontainers,
  )
  .dependsOn(benchmarks, native, httpApache, cats, zio, kyo, rapid, ox)

lazy val it = project
  .in(file("it"))
  .settings(commonSettings)
  .settings(unpublished)
  .settings(
    scalaVersion             := Versions.scala3Next,
    sourceLevel              := "3.10",
    Test / fork              := true,
    Test / parallelExecution := false,
    Test / envVars ++= sys.env.get("DOCKER_HOST").map("DOCKER_HOST" -> _).toMap,
    libraryDependencySchemes += Dependencies.zstdScheme,
    libraryDependencies ++= Seq(
      Dependencies.Testing.testcontainers,
      Dependencies.zstd                       % Test,
      Dependencies.Cats.catsEffectTesting,
      Dependencies.Benchmarks.referenceClient % Test,
      Dependencies.Sttp.fs2                   % Test,
      Dependencies.Http4s.emberClient,
    ),
  )
  .dependsOn(native, httpApache, http4s, sttp, cats, zio, kyo, rapid, ox, testkit, httpTestkit)

lazy val logging4s = project
  .in(file("integrations/logging4s"))
  .settings(commonSettings)
  .settings(
    name                  := "clickhouse4s-logging4s",
    mimaPreviousArtifacts := Set.empty,
    libraryDependencies += Dependencies.logging4s,
  )
  .dependsOn(core)

lazy val metrics4s = project
  .in(file("integrations/metrics4s"))
  .settings(commonSettings)
  .settings(
    name                  := "clickhouse4s-metrics4s",
    mimaPreviousArtifacts := Set.empty,
    libraryDependencies ++= Dependencies.metrics4s +: Dependencies.Metrics4s.all,
  )
  .dependsOn(core)

lazy val opentelemetry = project
  .in(file("integrations/opentelemetry"))
  .settings(commonSettings)
  .settings(
    name                  := "clickhouse4s-opentelemetry",
    mimaPreviousArtifacts := Set.empty,
    libraryDependencies += Dependencies.opentelemetry,
  )
  .dependsOn(core)

lazy val root = project
  .in(file("."))
  .settings(commonSettings)
  .settings(unpublished)
  .settings(name := "clickhouse4s")
  .aggregate(codec, codecNative, codecRowBinary, core, backend, runtime, testkit, httpTestkit, logging4s, metrics4s, opentelemetry, examples)
