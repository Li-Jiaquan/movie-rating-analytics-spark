import job.KafkaMovieProducer
import util.KafkaConfig
import util.MySqlConfig
import util.WatermarkUtil

// Kafka 生产者入口。
// 负责从 MySQL 读取评分事件，并把它们发送到 Kafka Topic 中。
object KafkaProducerApp extends App {
  // 课程要求的个人信息，用于输出防伪水印。
  val studentId = "231177010077"
  val studentName = "李家全"

  WatermarkUtil.printWatermark(studentId, studentName)
  // 打印当前发送所依赖的关键配置，便于在虚拟机上排查连接问题。
  println(s"Zookeeper 集群地址: ${KafkaConfig.zookeeperConnect}")
  println(s"Kafka 集群地址: ${KafkaConfig.bootstrapServers}")
  println(s"MySQL 数据源: ${MySqlConfig.maskedJdbcUrl}")
  println(s"MySQL 评分表: ${MySqlConfig.ratingTable}")
  println(s"发送评分数据到 Topic: ${KafkaConfig.topic}")

  // 真正执行 MySQL -> Kafka 的事件发送。
  KafkaMovieProducer.sendFromMySql()
  println("Kafka 评分事件发送完成。")
}
