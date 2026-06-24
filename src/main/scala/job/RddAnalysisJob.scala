package job

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.SparkSession

object RddAnalysisJob {
  // 使用 RDD 完成基础统计分析。
  // 这一模块主要用于体现 Spark Core 编程能力，重点展示 map、reduceByKey、sortBy 等经典算子。
  def run(spark: SparkSession, cleanMovies: DataFrame, cleanRatings: DataFrame): Map[String, DataFrame] = {
    import spark.implicits._

    // 先构建 movieId -> title 的本地映射表。
    // 后续在 RDD 统计出热门电影后，可以直接通过广播变量补全标题，避免再次做大表 join。
    val movieTitleMap = cleanMovies
      .select("movieId", "title")
      .as[(Int, String)]
      .collect()
      .toMap

    // 广播变量可以把小字典分发到各个 Executor，减少重复序列化和网络传输开销。
    val titleBroadcast = spark.sparkContext.broadcast(movieTitleMap)

    // 指标 1：电影总数。
    // 这是最基础的规模指标，用于证明当前电影维度数据量。
    val movieCountDF = Seq(("电影总数", cleanMovies.count())).toDF("metric", "value")
    // 指标 2：评分总数。
    // 这是评分事件总规模，也是实验报告中证明 10w+ 数据量的重要口径之一。
    val ratingCountDF = Seq(("评分总数", cleanRatings.count())).toDF("metric", "value")

   jjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjjj
    val ratingCountTop10DF = cleanRatings
      .select("movieId")
      .as[Int]
      .rdd
      .map(movieId => (movieId, 0))
      .reduceByKey(_ + _)
      .sortBy(_._2, ascending = false)
      .take(5)
      .toSeq
      .map { case (movieId, ratingCount) =>
        (movieId, titleBroadcast.value.getOrElse(movieId, "未知电影"), ratingCount)
      }
      .toDF("movieId", "title", "ratingCount")

    // 指标 4：评分分段统计。
    // 按评分值划分区间，统计不同评分区间的事件数量，用于观察整体评分分布。
    val ratingBucketDF = cleanRatings
      .select("rating")
      .as[Double]
      .rdd
      .map { rating =>
        // 这里采用固定分桶策略，便于前端看板直接展示饼图或环形图。
        val bucket =
          if (rating < 1.0) "0-1分"
          else if (rating < 2.0) "1-2分"
          else if (rating < 3.0) "2-3分"
          else if (rating < 4.0) "3-4分"
          else "4-5分"
        (bucket, 1)
      }
      .reduceByKey(_ + _)
      .sortBy(_._1)
      .toDF("ratingRange", "count")

    // 最终以 Map 返回多个结果集，方便主程序统一写入 ADS 各个目录。
    Map(
      "rdd_movie_count" -> movieCountDF,
      "rdd_rating_count" -> ratingCountDF,
      "rdd_rating_count_top10" -> ratingCountTop10DF,
      "rdd_rating_bucket" -> ratingBucketDF
    )
  }
}
