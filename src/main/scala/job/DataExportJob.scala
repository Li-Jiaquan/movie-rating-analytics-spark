package job

import org.apache.spark.sql.DataFrame
import util.ClusterConfig

// 数据导出模块。
// 负责将分析结果统一写入 ADS 层各目录，供后续 Dashboard 同步和展示。
object DataExportJob {
  def export(results: Map[String, DataFrame]): Unit = {
    results.foreach { case (name, df) =>
      // 每个结果集单独输出到一个 ADS 目录，便于后续脚本逐项同步。
      df.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv(ClusterConfig.resultPath(name))
    }
  }
}
