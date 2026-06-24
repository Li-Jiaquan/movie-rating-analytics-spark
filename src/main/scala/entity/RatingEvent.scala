package entity

// Kafka 传输用的评分事件模型。
// 字段保持精简，只保留消息发送和流式落地所必须的评分事实信息。
case class RatingEvent(
    userId: Int,
    movieId: Int,
    rating: Double,
    timestamp: Long
)
