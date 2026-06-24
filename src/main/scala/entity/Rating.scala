package entity

// 评分明细样例类。
// 用于表示清洗后的评分事件，并支持 Dataset 风格的统计与展示。
case class Rating(
    userId: Int,
    movieId: Int,
    rating: Double,
    timestamp: Long,
    ratingDate: String
)
