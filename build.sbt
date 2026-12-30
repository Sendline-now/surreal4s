import Dependencies.Versions
import com.typesafe.tools.mima.plugin.MimaKeys.mimaPreviousArtifacts

lazy val binaryCompatibleWith = Set("1.0.0")

lazy val sourceLevel = settingKey[String]("Scala source level")

Global / onLoad := {
  require(java.lang.Runtime.version().feature() >= 25, "Building surreal4s with Kyo requires JDK 25 or newer. Check JAVA_HOME.")
  (Global / onLoad).value
}

lazy val testJavaHome = sys.env.get("SURREAL4S_TEST_JAVA_HOME").map(file(_))

lazy val commonSettings = Seq(
  organization             := "now.sendline",
  organizationName         := "Sendline",
  organizationHomepage     := Some(uri("https://oss.sendline.now/")),
  homepage                 := Some(uri("https://oss.sendline.now/surreal4s/")),
  description              := "Pure-JVM Scala 3 client for SurrealDB 4.x with compiler-checked graph queries",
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
  Test / baseDirectory     := (LocalRootProject / baseDirectory).value,
  licenses                 := List(License.Apache2),
  pomIncludeRepository     := { _ => false },
  publishTo                := localStaging.value,
  scmInfo                  := Some(
    ScmInfo(
      uri("https://github.com/sendline-now/surreal4s"),
      "git@github.com:sendline-now/surreal4s.git",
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
  mimaPreviousArtifacts    := binaryCompatibleWith.map(organization.value %% moduleName.value % _),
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
  .settings(
    name := "surreal4s-codec",
    libraryDependencies += Dependencies.Testing.snakeYaml,
  )

lazy val core = project
  .in(file("core"))
  .settings(commonSettings)
  .settings(name := "surreal4s-core", libraryDependencies += Dependencies.Bridge4s.core)
  .dependsOn(codec)

lazy val testkit = project
  .in(file("testkit"))
  .settings(commonSettings)
  .settings(name := "surreal4s-testkit")
  .dependsOn(core)

lazy val cats = project
  .in(file("runtime/cats"))
  .settings(commonSettings)
  .settings(
    name := "surreal4s-cats",
    libraryDependencies ++= Dependencies.Cats.all,
  )
  .dependsOn(core, testkit % Test)

lazy val zio = project
  .in(file("runtime/zio"))
  .settings(commonSettings)
  .settings(
    name := "surreal4s-zio",
    libraryDependencies ++= Dependencies.Zio.all,
  )
  .dependsOn(core, testkit % Test)

lazy val kyo = project
  .in(file("runtime/kyo"))
  .settings(commonSettings)
  .settings(
    name                  := "surreal4s-kyo",
    mimaPreviousArtifacts := Set.empty,
    libraryDependencies ++= Dependencies.Kyo.all,
  )
  .dependsOn(core, testkit % Test)

lazy val rapid = project
  .in(file("runtime/rapid"))
  .settings(commonSettings)
  .settings(
    name := "surreal4s-rapid",
    libraryDependencies ++= Dependencies.Rapid.all,
  )
  .dependsOn(core, testkit % Test)

lazy val ox = project
  .in(file("runtime/ox"))
  .settings(commonSettings)
  .settings(
    name                  := "surreal4s-ox",
    mimaPreviousArtifacts := Set.empty,
    libraryDependencies ++= Dependencies.Ox.all,
  )
  .dependsOn(core, testkit % Test)

lazy val runtime = project
  .in(file("runtime"))
  .settings(commonSettings)
  .settings(unpublished)
  .aggregate(cats, zio, kyo, rapid, ox)

lazy val examples = project
  .in(file("examples"))
  .settings(commonSettings)
  .settings(unpublished)
  .dependsOn(cats, zio, kyo, rapid, ox, testkit)

lazy val benchmarks = project
  .in(file("benchmarks"))
  .enablePlugins(JmhPlugin)
  .settings(commonSettings)
  .settings(unpublished)
  .settings(
    Jmh / dependencyClasspath += Attributed.blank((Compile / packageBin).value),
    libraryDependencies ++= Dependencies.Benchmarks.all,
  )
  .dependsOn(codec)

lazy val clientBenchmarks = project
  .in(file("benchmarks/client"))
  .enablePlugins(JmhPlugin)
  .settings(commonSettings)
  .settings(unpublished)
  .settings(
    Test / fork              := true,
    Test / parallelExecution := false,
    Test / envVars ++= sys.env.get("DOCKER_HOST").map("DOCKER_HOST" -> _).toMap,
    Jmh / dependencyClasspath += Attributed.blank((Compile / packageBin).value),
    libraryDependencies ++= Seq(Dependencies.Benchmarks.surrealSdk, Dependencies.Testing.testcontainers),
  )
  .dependsOn(benchmarks, cats, zio, kyo, rapid, ox)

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
    libraryDependencies ++= Seq(Dependencies.Testing.testcontainers, Dependencies.Cats.catsEffectTesting),
  )
  .dependsOn(cats, zio, kyo, rapid, ox, testkit)

lazy val root = project
  .in(file("."))
  .settings(commonSettings)
  .settings(unpublished)
  .settings(name := "surreal4s")
  .aggregate(codec, core, runtime, testkit, examples)
