import entity.Movie
import entity.Rating
import job.DataCleanJob
import job.DataExportJob
import job.DataImportJob
import job.HdfsBootstrapJob
import job.RddAnalysisJob
import job.SqlAnalysisJob
import util.ClusterConfig
import util.KafkaConfig
import util.MySqlConfig
import util.SparkUtils
import util.StorageUtils
import util.WatermarkUtil

// 项目主批处理入口。
// 负责串联数据导入、数据清洗、RDD 分析、Spark SQL 分析与最终结果导出。
object MainApp extends App {
  // 课程要求的个人信息，用于输出防伪水印。
  val studentId = "231177010077"
  val studentName = "李家全"

  WatermarkUtil.printWatermark(studentId, studentName)

  // 创建 SparkSession，支持本地模式与 YARN 模式切换。
  val spark = SparkUtils.createSparkSession("SparkMovieCourseDesign")
  import spark.implicits._

  try {
    // 在 MySQL 作为源数据且运行在集群模式时，先把电影基础数据同步到 HDFS ODS。
    if (ClusterConfig.sourceStorage == "mysql" && (ClusterConfig.runMode == "yarn" || ClusterConfig.runMode == "cluster")) {
      HdfsBootstrapJob.syncMoviesFromMySql(spark)
    }

    // 优先读取已经落地到 HDFS 的 ODS 数据；
    // 如果 ODS 不存在，则在 MySQL 模式下直接从 MySQL 读取；
    // 最后再回退到本地 CSV，便于本地开发和演示。
    val movieSourcePath =
      if (StorageUtils.pathExists(spark, ClusterConfig.moviesOdsPath)) ClusterConfig.moviesOdsPath
      else if (ClusterConfig.sourceStorage == "mysql") MySqlConfig.maskedJdbcUrl
      else ClusterConfig.localMoviesPath
    val ratingSourcePath =
      if (StorageUtils.pathExists(spark, KafkaConfig.streamingOutputDir)) KafkaConfig.streamingOutputDir
      else if (ClusterConfig.sourceStorage == "mysql") MySqlConfig.maskedJdbcUrl
      else ClusterConfig.localRatingsPath

    val rawMovies =
      if (StorageUtils.pathExists(spark, ClusterConfig.moviesOdsPath)) DataImportJob.loadMovies(spark, movieSourcePath)
      else if (ClusterConfig.sourceStorage == "mysql") DataImportJob.loadMoviesFromMySql(spark)
      else DataImportJob.loadMovies(spark, movieSourcePath)

    val rawRatings =
      if (StorageUtils.pathExists(spark, KafkaConfig.streamingOutputDir)) DataImportJob.loadRatings(spark, ratingSourcePath)
      else if (ClusterConfig.sourceStorage == "mysql") DataImportJob.loadRatingsFromMySql(spark)
      else DataImportJob.loadRatings(spark, ratingSourcePath)

    // 打印本轮运行时的数据源信息，便于调试和实验报告记录。
    println(s"原始数据源模式: ${ClusterConfig.sourceStorage}")
    println(s"电影数据源: $movieSourcePath")
    println(s"评分数据源: $ratingSourcePath")

    // 先完成 ODS -> DWD 的清洗，并缓存清洗结果，避免后续重复计算。
    val cleanMovies = DataCleanJob.cleanMovies(rawMovies).cache()
    val cleanRatings = DataCleanJob.cleanRatings(rawRatings).cache()
    DataCleanJob.saveCleanData(cleanMovies, cleanRatings)

    // 转为 Dataset 主要是为了体现课程中的样例类与 Dataset 使用方式。
    val movieDS = cleanMovies.as[Movie]
    val ratingDS = cleanRatings.as[Rating]
    println(s"清洗后电影数: ${movieDS.count()}")
    println(s"清洗后评分数: ${ratingDS.count()}")

    // 构建宽表明细，为类型分析和 SQL 分析提供统一输入。
    val detailDF = DataCleanJob.buildMovieRatingDetail(cleanMovies, cleanRatings).cache()

    // 分别执行 RDD 分析和 SQL 分析，再把所有结果合并统一输出。
    val rddResults = RddAnalysisJob.run(spark, cleanMovies, cleanRatings)
    val sqlResults = SqlAnalysisJob.run(spark, cleanMovies, cleanRatings, detailDF)
    val allResults = rddResults ++ sqlResults

    // 控制台预览每个分析结果，方便实验过程中快速确认处理是否正确。
    allResults.foreach { case (name, df) =>
      println(s"===== $name =====")
      df.show(10, truncate = false)
    }

    // 将所有分析结果写入 ADS 层，供 Dashboard 同步展示。
    DataExportJob.export(allResults)
  } finally {
    // 无论成功或失败都释放 Spark 资源。
    spark.stop()
  }
}
