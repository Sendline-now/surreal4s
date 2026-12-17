import sbt.*

object Dependencies {

  object Versions {
    val scala3     = "3.9.0"
    val scala3Next = "3.10.1"

    val catsEffect        = "3.7.1"
    val catsEffectTesting = "1.8.0"
    val fs2               = "3.16.0"

    val zio = "2.1.27"

    val kyo = "1.0.0-RC7"

    val rapid = "2.10.0"

    val borer      = "1.19.0"
    val surrealSdk = "3.0.0"

    val scalatest      = "3.2.20"
    val snakeYaml      = "2.4"
    val testcontainers = "2.0.5"
  }

  object Cats {
    val catsEffect        = "org.typelevel" %% "cats-effect"                   % Versions.catsEffect
    val fs2Core           = "co.fs2"        %% "fs2-core"                      % Versions.fs2
    val catsEffectTesting = "org.typelevel" %% "cats-effect-testing-scalatest" % Versions.catsEffectTesting % Test

    val all: Seq[ModuleID] = Seq(catsEffect, fs2Core, catsEffectTesting)
  }

  object Zio {
    val zio        = "dev.zio" %% "zio"         % Versions.zio
    val zioStreams = "dev.zio" %% "zio-streams" % Versions.zio

    val all: Seq[ModuleID] = Seq(zio, zioStreams)
  }

  object Kyo {
    val kyoCore = ("io.getkyo" %% "kyo-core" % Versions.kyo).excludeAll(ExclusionRule("org.openjdk.jmh"))

    val all: Seq[ModuleID] = Seq(kyoCore)
  }

  object Rapid {
    val rapidCore = "com.outr" %% "rapid-core" % Versions.rapid
    val rapidTest = "com.outr" %% "rapid-test" % Versions.rapid % Test

    val all: Seq[ModuleID] = Seq(rapidCore, rapidTest)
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
