package util

// MySQL 连接配置。
// 支持从 JVM 参数或环境变量动态读取，便于在宿主机和虚拟机之间切换。
object MySqlConfig {
  val host: String = sys.props
    .get("mysql.host")
    .orElse(sys.env.get("MYSQL_HOST"))
    .getOrElse("192.168.153.129")

  val port: String = sys.props
    .get("mysql.port")
    .orElse(sys.env.get("MYSQL_PORT"))
    .getOrElse("3306")

  val database: String = sys.props
    .get("mysql.database")
    .orElse(sys.env.get("MYSQL_DATABASE"))
    .getOrElse("spark_movie")

  val user: String = sys.props
    .get("mysql.user")
    .orElse(sys.env.get("MYSQL_USER"))
    .getOrElse("root")

  val password: String = sys.props
    .get("mysql.password")
    .orElse(sys.env.get("MYSQL_PASSWORD"))
    .getOrElse("")

  val movieTable: String = sys.props
    .get("mysql.moviesTable")
    .orElse(sys.env.get("MYSQL_MOVIES_TABLE"))
    .getOrElse("movies")

  val ratingTable: String = sys.props
    .get("mysql.ratingsTable")
    .orElse(sys.env.get("MYSQL_RATINGS_TABLE"))
    .getOrElse("rating_events")

  val siteMovieTable: String = sys.props
    .get("mysql.siteMoviesTable")
    .orElse(sys.env.get("MYSQL_SITE_MOVIES_TABLE"))
    .getOrElse("site_movie_source")

  val fetchSize: Int = sys.props
    .get("mysql.fetchSize")
    .orElse(sys.env.get("MYSQL_FETCH_SIZE"))
    .flatMap(value => scala.util.Try(value.toInt).toOption)
    .getOrElse(1000)

  // JDBC 完整连接串，包含编码、时区、批量写入和游标读取等参数。
  val jdbcUrl: String =
    s"jdbc:mysql://$host:$port/$database?useUnicode=true&characterEncoding=UTF-8&serverTimezone=Asia/Shanghai&useSSL=false&allowPublicKeyRetrieval=true&rewriteBatchedStatements=true&useCursorFetch=true"

  // 屏蔽掉密码后的 JDBC 地址，主要用于日志打印。
  def maskedJdbcUrl: String = s"jdbc:mysql://$host:$port/$database"
}
