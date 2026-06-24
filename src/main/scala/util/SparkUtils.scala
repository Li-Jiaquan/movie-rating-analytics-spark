package util

import org.apache.spark.sql.SparkSession

// SparkSession 工具类。
// 负责根据当前运行模式统一创建 SparkSession，避免各入口程序重复配置。
object SparkUtils {
  def createSparkSession(appName: String): SparkSession = {
    val builder = SparkSession
      .builder()
      .appName(appName)
      // 控制 shuffle 分区数量，适配当前单节点/轻量集群实验环境。
      .config("spark.sql.shuffle.partitions", "4")
      .config("spark.hadoop.fs.defaultFS", ClusterConfig.fsDefaultFs)

    val configuredBuilder = if (ClusterConfig.runMode == "yarn") {
      // YARN 模式下，作业提交到资源管理器执行。
      builder
        .master(ClusterConfig.yarnMaster)
        .config("spark.submit.deployMode", "client")
        .config("spark.yarn.resourceManager.address", ClusterConfig.resourceManagerHost)
    } else {
      // 本地模式主要用于开发调试。
      builder.master(ClusterConfig.localMaster)
    }

    configuredBuilder.getOrCreate()
  }
}
