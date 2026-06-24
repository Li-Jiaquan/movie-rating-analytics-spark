package job

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.SparkSession
import util.MySqlConfig

// 数据导入模块。
// 负责从本地/HDFS CSV 或 MySQL 中读取原始数据，为清洗和分析阶段提供统一输入。
object DataImportJob {
  // 从 CSV 读取电影原始数据。
  def loadMovies(spark: SparkSession, path: String): DataFrame = {
    spark.read
      .option("header", "true")
      .option("inferSchema", "false")
      .csv(path)
  }

  // 从 CSV 读取评分原始数据。
  def loadRatings(spark: SparkSession, path: String): DataFrame = {
    spark.read
      .option("header", "true")
      .option("inferSchema", "false")
      .csv(path)
  }

  // 抽取公共的 JDBC 读取逻辑，避免电影表和评分表分别重复配置。
  private def loadFromMySql(spark: SparkSession, query: String): DataFrame = {
    spark.read
      .format("jdbc")
      .option("url", MySqlConfig.jdbcUrl)
      .option("driver", "com.mysql.cj.jdbc.Driver")
      .option("user", MySqlConfig.user)
      .option("password", MySqlConfig.password)
      .option("dbtable", s"($query) t")
      .option("fetchsize", MySqlConfig.fetchSize.toString)
      .load()
  }

  // 从 MySQL 读取电影维度数据。
  def loadMoviesFromMySql(spark: SparkSession): DataFrame = {
    loadFromMySql(
      spark,
      s"""
         |SELECT movieId, title, genres
         |FROM ${MySqlConfig.movieTable}
         |ORDER BY movieId
         |""".stripMargin
    )
  }

  // 从 MySQL 读取评分事件数据。
  def loadRatingsFromMySql(spark: SparkSession): DataFrame = {
    loadFromMySql(
      spark,
      s"""
         |SELECT userId, movieId, rating, timestamp
         |FROM ${MySqlConfig.ratingTable}
         |ORDER BY id
         |""".stripMargin
    )
  }
}
