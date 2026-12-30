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

    val borer      = "1.19.0"
    val surrealSdk = "3.0.0"

    val scalatest      = "3.2.20"
    val snakeYaml      = "2.7"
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

  object Benchmarks {
    val borer           = "io.bullet"    %% "borer-core"       % Versions.borer
    val borerDerivation = "io.bullet"    %% "borer-derivation" % Versions.borer
    val surrealSdk      = "com.surrealdb" % "surrealdb"        % Versions.surrealSdk

    val all: Seq[ModuleID] = Seq(borer, borerDerivation)
  }

  object Testing {
    val scalatest      = "org.scalatest"     %% "scalatest"      % Versions.scalatest      % Test
    val snakeYaml      = "org.yaml"           % "snakeyaml"      % Versions.snakeYaml      % Test
    val testcontainers = "org.testcontainers" % "testcontainers" % Versions.testcontainers % Test

    val all: Seq[ModuleID] = Seq(scalatest)
  }

}
