package util

import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

// 防伪水印工具类。
// 按课程要求输出“学号 + 姓名 + 时间”，用于证明程序运行来源。
object WatermarkUtil {
  private val formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")

  // 在程序启动时打印当前运行者信息。
  def printWatermark(studentId: String, studentName: String): Unit = {
    val now = LocalDateTime.now().format(formatter)
    println(s"课程设计防伪水印: 学号=$studentId, 姓名=$studentName, 时间=$now")
  }
}
