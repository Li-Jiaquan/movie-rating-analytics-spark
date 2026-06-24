package job

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.StreamingQuery
import org.apache.spark.sql.types.DoubleType
import org.apache.spark.sql.types.LongType
import org.apache.spark.sql.types.IntegerType
import org.apache.spark.sql.types.StructField
import org.apache.spark.sql.types.StructType
import util.KafkaConfig

// Kafka 流式采集任务。
// 负责把 Kafka 中的 JSON 评分事件解析为结构化数据，并以流的方式落地到 HDFS ODS。
object KafkaCollectJob {
  // 明确定义消息体结构，避免依赖自动推断造成字段不稳定。
  private val ratingSchema = StructType(
    Seq(
      StructField("userId", IntegerType, nullable = false),
      StructField("movieId", IntegerType, nullable = false),
      StructField("rating", DoubleType, nullable = false),
      StructField("timestamp", LongType, nullable = false)
    )
  )

  // 启动 Structured Streaming 查询。
  def start(spark: SparkSession): StreamingQuery = {
    // 从 Kafka 订阅评分 Topic，startingOffsets=earliest 可保证重跑时从最早消息开始消费。
    val kafkaSource = spark.readStream
      .format("kafka")
      .option("kafka.bootstrap.servers", KafkaConfig.bootstrapServers)
      .option("subscribe", KafkaConfig.topic)
      .option("startingOffsets", "earliest")
      .load()

    // 将 Kafka 的 value 字段解析成业务可用的评分明细结构。
    val parsedStream = parseKafkaValue(kafkaSource)

    // 以追加模式写入 HDFS ODS，同时开启 checkpoint 以支持断点恢复。
    parsedStream.writeStream
      .format("csv")
      .option("path", KafkaConfig.streamingOutputDir)
      .option("checkpointLocation", KafkaConfig.checkpointDir)
      .option("header", "true")
      .outputMode("append")
      .start()
  }

  // 解析 Kafka value 中的 JSON 文本。
  def parseKafkaValue(kafkaSource: DataFrame): DataFrame = {
    kafkaSource
      .selectExpr("CAST(value AS STRING) AS jsonValue")
      .select(from_json(col("jsonValue"), ratingSchema).as("data"))
      .select("data.*")
  }
}
