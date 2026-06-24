package job

import entity.RatingEvent
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringSerializer
import util.KafkaConfig
import util.MySqlConfig

import java.sql.Connection
import java.sql.DriverManager
import java.sql.ResultSet
import java.sql.Statement
import java.nio.file.Files
import java.nio.file.Paths
import java.util.Properties
import scala.jdk.CollectionConverters._

// Kafka 生产模块。
// 负责把评分事件组织为 JSON 消息，并发送到 Kafka Topic。
object KafkaMovieProducer {
  // 构建 KafkaProducer，统一封装连接参数和序列化器配置。
  private def buildProducer(): KafkaProducer[String, String] = {
    val props = new Properties()
    props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KafkaConfig.bootstrapServers)
    props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, classOf[StringSerializer].getName)
    props.put(ProducerConfig.ACKS_CONFIG, "all")
    new KafkaProducer[String, String](props)
  }

  // 将评分事件组装成 JSON 字符串并发送到 Kafka。
  private def sendEvent(producer: KafkaProducer[String, String], topic: String, event: RatingEvent): Unit = {
    val json =
      s"""{"userId":${event.userId},"movieId":${event.movieId},"rating":${event.rating},"timestamp":${event.timestamp}}"""
    producer.send(new ProducerRecord[String, String](topic, event.movieId.toString, json))
  }

  // 旧版 CSV 发数入口。
  // 目前主要保留用于本地演示或兼容早期 CSV 版本数据源。
  def sendFromCsv(csvPath: String, topic: String = KafkaConfig.topic): Unit = {
    val producer = buildProducer()

    try {
      // 跳过表头后逐行读取并转成 RatingEvent。
      val lines = Files.readAllLines(Paths.get(csvPath)).asScala.drop(1)
      lines.foreach { line =>
        val fields = line.split(",", -1).map(_.trim)
        if (fields.length >= 4) {
          val event = RatingEvent(
            userId = fields(0).toInt,
            movieId = fields(1).toInt,
            rating = fields(2).toDouble,
            timestamp = fields(3).toLong
          )
          sendEvent(producer, topic, event)
        }
      }
      producer.flush()
    } finally {
      producer.close()
    }
  }

  // 当前主方案：从 MySQL 读取评分事件并发送到 Kafka。
  def sendFromMySql(topic: String = KafkaConfig.topic): Unit = {
    Class.forName("com.mysql.cj.jdbc.Driver")

    val producer = buildProducer()
    // 使用 JDBC 逐批拉取评分事件，避免一次性把全部 10w+ 数据加载到内存中。
    val connection = DriverManager.getConnection(MySqlConfig.jdbcUrl, MySqlConfig.user, MySqlConfig.password)
    val statement = connection.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)
    statement.setFetchSize(MySqlConfig.fetchSize)

    var sentCount = 0L

    try {
      val resultSet = statement.executeQuery(
        s"""
           |SELECT userId, movieId, rating, timestamp
           |FROM ${MySqlConfig.ratingTable}
           |ORDER BY id
           |""".stripMargin
      )

      // 顺序遍历 ResultSet，将每条评分事件实时发送到 Kafka。
      while (resultSet.next()) {
        val event = RatingEvent(
          userId = resultSet.getInt("userId"),
          movieId = resultSet.getInt("movieId"),
          rating = resultSet.getDouble("rating"),
          timestamp = resultSet.getLong("timestamp")
        )
        sendEvent(producer, topic, event)
        sentCount += 1
        // 每发送 10000 条打印一次进度，便于观察大批量发数过程。
        if (sentCount % 10000 == 0) {
          println(s"已发送评分事件: $sentCount")
        }
      }

      producer.flush()
      println(s"MySQL -> Kafka 发送完成，总事件数: $sentCount")
    } finally {
      // 显式释放 JDBC 与 Kafka 资源，避免连接泄漏。
      statement.close()
      connection.close()
      producer.close()
    }
  }
}
