package job

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import util.ClusterConfig

object DataCleanJob {
  // 清洗电影基础信息。
  // 这一阶段的目标是把 ODS 层原始电影数据整理成可直接参与分析的标准化电影维表。
  def cleanMovies(rawMovies: DataFrame): DataFrame = {
    rawMovies
      // 电影编号、标题、类型是后续所有分析的基础字段，任何一个缺失都无法继续使用。
      .na.drop(Seq("movieId", "title", "genres"))
      // 按 movieId 去重，避免同一部电影因重复导入导致统计翻倍。
      .dropDuplicates("movieId")
      // 明确字段类型，避免后续 join 和聚合时出现隐式转换问题。
      .withColumn("movieId", col("movieId").cast("int"))
      // 从标题末尾的 "(年份)" 中提取上映年份，供年份趋势分析使用。
      .withColumn("year", regexp_extract(col("title"), "\\((\\d{4})\\)$", 1).cast("int"))
      // movieId 必须合法，否则无法与评分表建立主键关联。
      .filter(col("movieId").isNotNull)
      // 标题为空字符串的记录不保留，否则展示和统计都没有业务意义。
      .filter(length(trim(col("title"))) > 0)
      // 去掉空类型和平台默认的无类型占位值，避免类型分析失真。
      .filter(col("genres").isNotNull && trim(col("genres")) =!= "(no genres listed)")
      // 没有年份的电影无法参与上映年份趋势分析，因此在清洗阶段剔除。
      .filter(col("year").isNotNull)
  }

  // 清洗评分事件数据。
  // 这一阶段将原始评分流规范化，保证每条记录都可以安全进入 RDD 和 SQL 分析。
  def cleanRatings(rawRatings: DataFrame): DataFrame = {
    rawRatings
      // 评分事件最关键的四个字段均不能为空：谁评的、评了哪部、评多少、什么时候评。
      .na.drop(Seq("userId", "movieId", "rating", "timestamp"))
      // 用 userId + movieId + timestamp 识别一条评分事件，避免重复采集造成重复统计。
      .dropDuplicates("userId", "movieId", "timestamp")
      // 统一字段类型，便于后续做数值过滤、时间转换与聚合统计。
      .withColumn("userId", col("userId").cast("int"))
      .withColumn("movieId", col("movieId").cast("int"))
      .withColumn("rating", col("rating").cast("double"))
      .withColumn("timestamp", col("timestamp").cast("long"))
      // 评分事件必须能唯一定位用户和电影，否则不具备分析价值。
      .filter(col("userId").isNotNull && col("movieId").isNotNull)
      // 保证评分落在业务允许范围内，排除异常脏数据。
      .filter(col("rating").between(0.0, 5.0))
      // 将 Unix 时间戳转换为日期字符串，供日趋势分析使用。
      .withColumn("ratingDate", from_unixtime(col("timestamp"), "yyyy-MM-dd"))
  }

  // 构建电影评分明细宽表。
  // 该结果将电影基础信息和评分事件打通，并把多值类型拆成单值类型，便于按类型分析。
  def buildMovieRatingDetail(cleanMovies: DataFrame, cleanRatings: DataFrame): DataFrame = {
    cleanRatings
      // 通过 movieId 将评分事实表和电影维表进行内连接，只保留两侧都存在的有效数据。
      .join(cleanMovies, Seq("movieId"), "inner")
      // 一部电影可能同时属于多个类型，这里拆分为多行，便于按 genre 分组统计。
      .withColumn("genre", explode(split(col("genres"), "\\|")))
      // 保险过滤一次空类型，避免拆分后出现空字符串脏值。
      .filter(length(trim(col("genre"))) > 0)
  }

  // 将清洗结果写入 DWD 层。
  // 这里使用 overwrite 是为了保证每次全链路重跑后 DWD 都是最新结果。
  def saveCleanData(cleanMovies: DataFrame, cleanRatings: DataFrame): Unit = {
    // coalesce(1) 是为了课程作业演示和后续查看方便，单文件输出更直观。
    cleanMovies.coalesce(1).write.mode("overwrite").option("header", "true").csv(ClusterConfig.moviesCleanPath)
    cleanRatings.coalesce(1).write.mode("overwrite").option("header", "true").csv(ClusterConfig.ratingsCleanPath)
  }
}
