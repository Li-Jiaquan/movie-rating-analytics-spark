package util

import org.apache.hadoop.fs.FileSystem
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession

import java.net.URI
import java.nio.file.Files
import java.nio.file.Paths
import scala.util.Try

// 存储辅助工具。
// 用于统一判断本地路径和 HDFS 路径是否存在，方便主程序自动选择数据源。
object StorageUtils {
  def pathExists(spark: SparkSession, path: String): Boolean = {
    Try {
      if (path.startsWith("hdfs://")) {
        // HDFS 路径使用 Hadoop FileSystem API 判断。
        val fs = FileSystem.get(URI.create(path), spark.sparkContext.hadoopConfiguration)
        fs.exists(new Path(path))
      } else {
        // 本地路径使用 Java NIO 判断。
        Files.exists(Paths.get(path))
      }
    }.getOrElse(false)
  }
}
