package job

import org.apache.spark.sql.SparkSession
import util.ClusterConfig

// HDFS 初始化补数模块。
// 当源数据位于 MySQL 时，负责把电影基础数据同步到 HDFS ODS，供后续批处理直接读取。
object HdfsBootstrapJob {
  def syncMoviesFromMySql(spark: SparkSession): Unit = {
    // 电影维度数据量较小，直接整表读取并覆盖写入 ODS 即可。
    val moviesDF = DataImportJob.loadMoviesFromMySql(spark)
    moviesDF.coalesce(1).write.mode("overwrite").option("header", "true").csv(ClusterConfig.moviesOdsPath)
  }
}
