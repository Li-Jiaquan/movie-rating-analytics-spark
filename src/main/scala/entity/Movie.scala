package entity

// 电影维度样例类。
// 用于承接清洗后的电影基础信息，并支持 DataFrame -> Dataset 转换。
case class Movie(
    movieId: Int,
    title: String,
    genres: String,
    year: Int
)
