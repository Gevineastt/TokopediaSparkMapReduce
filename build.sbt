ThisBuild / version := "0.1.0-SNAPSHOT"
ThisBuild / scalaVersion := "2.12.10"

val sparkVersion = "3.1.1"

lazy val root = (project in file("."))
  .settings(
    name := "TokopediaSparkMapReduce",
    libraryDependencies += "org.apache.spark" %% "spark-core" % sparkVersion % "provided"
  )