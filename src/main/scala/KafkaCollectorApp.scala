import job.KafkaCollectJob
import util.ClusterConfig
import util.KafkaConfig
import util.SparkUtils
import util.WatermarkUtil

// Kafka 采集端入口。
// 负责启动 Spark Structured Streaming，从 Kafka 持续读取评分事件并写入 HDFS ODS。
object KafkaCollectorApp extends App {
  // 课程要求的个人信息，用于输出防伪水印。
  val studentId = "231177010077"
  val studentName = "李家全"

  WatermarkUtil.printWatermark(studentId, studentName)

  // 创建流式任务所需的 SparkSession。
  val spark = SparkUtils.createSparkSession("KafkaMovieCollector")
  try {
    // 打印本次采集的关键连接信息。
    println(s"连接 Zookeeper 集群: ${KafkaConfig.zookeeperConnect}")
    println(s"连接 Kafka 集群: ${KafkaConfig.bootstrapServers}")
    println(s"HDFS 地址: ${ClusterConfig.hdfsUri}")
    println(s"订阅 Topic: ${KafkaConfig.topic}")
    println(s"采集结果输出目录: ${KafkaConfig.streamingOutputDir}")

    // 启动流式查询并持续等待，直到任务被手动停止。
    val query = KafkaCollectJob.start(spark)
    query.awaitTermination()
  } finally {
    // 任务结束时释放 Spark 资源。
    spark.stop()
  }
}
