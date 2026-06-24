package util

// Kafka 相关配置。
// 统一维护 ZooKeeper、Broker、Topic、checkpoint 和流式输出目录。
object KafkaConfig {
  val zookeeperConnect: String = "192.168.153.129:2181"
  val bootstrapServers: String = "192.168.153.129:9092"
  val topic: String = "movie_ratings"
  // checkpoint 用于 Structured Streaming 断点恢复。
  val checkpointDir: String = s"${ClusterConfig.hdfsBasePath}/checkpoint/movie_ratings"
  // 流式采集结果默认写入 ODS 评分目录。
  val streamingOutputDir: String = ClusterConfig.ratingsOdsPath
}
