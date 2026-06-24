package job

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object SqlAnalysisJob {
  // 使用 DataFrame 与 Spark SQL 完成结构化分析。
  // 这一模块主要体现课程中的 Spark SQL、聚合分析、临时视图和窗口函数能力。
  def run(
      spark: SparkSession,
      cleanMovies: DataFrame,
      cleanRatings: DataFrame,
      detailDF: DataFrame
  ): Map[String, DataFrame] = {
    // 先注册临时视图，后续可以直接使用 SQL 语句进行分析。
    cleanMovies.createOrReplaceTempView("movies")
    cleanRatings.createOrReplaceTempView("ratings")
    detailDF.createOrReplaceTempView("movie_rating_detail")

    // 电影总数用于计算类型电影数量占比。
    val totalMovieCount = cleanMovies.count()

    // 指标 1：每部电影的平均评分与评分次数。
    // 这里使用 DataFrame DSL 完成聚合，展示 DSL 风格的结构化分析能力。
    val movieAvgRatingDF = detailDF
      .groupBy("movieId", "title")
      .agg(
        round(avg("rating"), 2).as("avgRating"),
        count("rating").as("ratingCount")
      )
      .orderBy(desc("avgRating"), desc("ratingCount"))

    // 指标 2：各类型电影数量及其占比。
    // countDistinct(movieId) 用于避免同一电影被多次评分后重复计入类型电影数。
    val genreCountDF = detailDF
      .groupBy("genre")
      .agg(countDistinct("movieId").as("movieCount"))
      .withColumn("ratio", round(col("movieCount") / lit(totalMovieCount.toDouble), 4))
      .orderBy(desc("movieCount"))

    // 指标 3：各类型平均评分和评分事件数。
    // 这里改用 Spark SQL 写法，体现 SQL 方式同样可以完成复杂聚合分析。
    val genreAvgRatingDF = spark.sql(
      """
        |SELECT
        |  genre,
        |  ROUND(AVG(rating), 2) AS avgRating,
        |  COUNT(*) AS ratingCount
        |FROM movie_rating_detail
        |GROUP BY genre
        |ORDER BY avgRating DESC, ratingCount DESC
        |""".stripMargin
    )

    // 指标 4：热门电影 Top10。
    // 热门程度以评分次数为主排序，平均分作为次排序条件。
    val hotMovieTop10DF = spark.sql(
      """
        |SELECT
        |  movieId,
        |  title,
        |  COUNT(*) AS ratingCount,
        |  ROUND(AVG(rating), 2) AS avgRating
        |FROM movie_rating_detail
        |GROUP BY movieId, title
        |ORDER BY ratingCount DESC, avgRating DESC
        |LIMIT 10
        |""".stripMargin
    )

    // 指标 5：高分电影 Top10。
    // 使用 HAVING COUNT(*) >= 2 过滤样本过少的电影，避免只有 1 次评分导致均值失真。
    val highScoreMovieTop10DF = spark.sql(
      """
        |SELECT
        |  movieId,
        |  title,
        |  ROUND(AVG(rating), 2) AS avgRating,
        |  COUNT(*) AS ratingCount
        |FROM movie_rating_detail
        |GROUP BY movieId, title
        |HAVING COUNT(*) >= 2
        |ORDER BY avgRating DESC, ratingCount DESC
        |LIMIT 10
        |""".stripMargin
    )

    // 指标 6：上映年份趋势。
    // 统计每一年收录了多少部电影，用于展示影片上映年代分布。
    val yearTrendDF = cleanMovies
      .groupBy("year")
      .agg(count("movieId").as("movieCount"))
      .orderBy("year")

    // 指标 7：各类型评分前 3 的电影。
    // 这里使用窗口函数 ROW_NUMBER()，是 Spark SQL 进阶知识点的重要体现。
    // 分组逻辑：先按 genre 分区，再按平均分、评分次数、片名排序，为每个类型产生名次。
    val genreTop3DF = spark.sql(
      """
        |SELECT genre, title, avgRating, ratingCount, rankNo
        |FROM (
        |  SELECT
        |    genre,
        |    title,
        |    ROUND(AVG(rating), 2) AS avgRating,
        |    COUNT(*) AS ratingCount,
        |    ROW_NUMBER() OVER (
        |      PARTITION BY genre
        |      ORDER BY AVG(rating) DESC, COUNT(*) DESC, title ASC
        |    ) AS rankNo
        |  FROM movie_rating_detail
        |  GROUP BY genre, title
        |  HAVING COUNT(*) >= 2
        |) t
        |WHERE rankNo <= 3
        |ORDER BY genre, rankNo
        |""".stripMargin
    )

    // 指标 8：评分时间趋势。
    // 将评分事件按日期聚合，观察评分行为随时间的变化情况。
    val dailyRatingTrendDF = cleanRatings
      .groupBy("ratingDate")
      .agg(count("*").as("ratingCount"))
      .orderBy("ratingDate")

    // 返回多个分析结果，供主程序统一输出到 ADS 层不同目录。
    Map(
      "df_movie_avg_rating" -> movieAvgRatingDF,
      "sql_genre_count" -> genreCountDF,
      "sql_genre_avg_rating" -> genreAvgRatingDF,
      "sql_hot_movie_top10" -> hotMovieTop10DF,
      "sql_high_score_movie_top10" -> highScoreMovieTop10DF,
      "sql_year_trend" -> yearTrendDF,
      "sql_genre_top3" -> genreTop3DF,
      "sql_daily_rating_trend" -> dailyRatingTrendDF
    )
  }
}
