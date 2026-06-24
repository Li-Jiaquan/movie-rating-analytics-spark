package util

// 集群级统一配置。
// 负责管理运行模式、数据源类型以及 ODS/DWD/ADS 各层路径。
object ClusterConfig {
  // 当前默认运行在 YARN 模式，可根据需要切换为本地模式。
  val runMode: String = "yarn"
  val yarnMaster: String = "yarn"
  val localMaster: String = "local[*]"
  // 允许通过 JVM 参数或环境变量切换源数据来源，便于兼容 MySQL 与 CSV 两种方案。
  val sourceStorage: String = sys.props
    .get("movie.source.storage")
    .orElse(sys.env.get("MOVIE_SOURCE_STORAGE"))
    .getOrElse("mysql")
    .toLowerCase

  // HDFS 与 YARN 资源管理地址。
  val hdfsUri: String = "hdfs://192.168.153.129:9000"
  val fsDefaultFs: String = hdfsUri
  val resourceManagerHost: String = "192.168.153.129:8032"

  // 本地开发模式下使用的原始 CSV 路径。
  val localMoviesPath: String = "data/raw/movies.csv"
  val localRatingsPath: String = "data/raw/ratings.csv"

  // 数仓分层目录：ODS 存原始数据，DWD 存清洗明细，ADS 存分析结果。
  val hdfsBasePath: String = s"$hdfsUri/movie"
  val odsBasePath: String = s"$hdfsBasePath/ods"
  val dwdBasePath: String = s"$hdfsBasePath/dwd"
  val adsBasePath: String = s"$hdfsBasePath/ads"

  val moviesOdsPath: String = s"$odsBasePath/movies"
  val ratingsOdsPath: String = s"$odsBasePath/ratings_stream"

  val moviesCleanPath: String = s"$dwdBasePath/movies_clean"
  val ratingsCleanPath: String = s"$dwdBasePath/ratings_clean"

  // 根据结果名称生成 ADS 输出目录。
  def resultPath(name: String): String = s"$adsBasePath/$name"
}
