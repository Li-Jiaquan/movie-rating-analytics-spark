ThisBuild / version := "0.1.0"
ThisBuild / scalaVersion := "2.12.18"

lazy val root = (project in file("."))
  .settings(
    name := "SparkMovieDesign",
    libraryDependencies ++= Seq(
      "org.apache.spark" %% "spark-core" % "3.5.8",
      "org.apache.spark" %% "spark-sql" % "3.5.8",
      "org.apache.spark" %% "spark-sql-kafka-0-10" % "3.5.8",
      "org.apache.kafka" % "kafka-clients" % "3.6.2",
      "org.apache.hadoop" % "hadoop-client" % "3.4.1",
      "com.mysql" % "mysql-connector-j" % "8.4.0"
    )
  )
