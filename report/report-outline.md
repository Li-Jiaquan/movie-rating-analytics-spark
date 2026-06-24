# 实验报告提纲

## 1. 课题背景与研究意义

- 说明电影评分数据分析的现实意义
- 说明 Spark 在大数据处理中的作用

## 2. 开发环境

- 操作系统：Windows
- 开发工具：IDEA
- 开发语言：Scala
- 构建工具：sbt
- 集群组件：Hadoop、Zookeeper、Kafka
- 计算框架：Spark 3.5.x
- 存储组件：HDFS
- 资源调度：YARN
- 运行模式：`local[*]` / `yarn`

## 3. 系统总体设计

- 总体流程：Zookeeper/Kafka采集 -> Spark Streaming落地到HDFS ODS -> 数据清洗写入HDFS DWD -> RDD分析/SQL分析写入HDFS ADS
- 模块划分：
  - `KafkaProducerApp`
  - `KafkaCollectorApp`
  - `HdfsBootstrapJob`
  - `DataImportJob`
  - `DataCleanJob`
  - `RddAnalysisJob`
  - `SqlAnalysisJob`
  - `DataExportJob`

## 4. 关键技术说明

- `Zookeeper` 对 Kafka 集群的协调作用
- `Kafka` Topic 采集评分事件
- `HDFS` 原始层、清洗层、应用层存储
- `YARN` 对 Spark 作业的资源调度
- `SparkSession` 的创建与关闭
- `Structured Streaming` 消费 Kafka 数据
- `RDD` 的 `map`、`reduceByKey`、`sortBy`
- `DataFrame` 的 `groupBy`、`agg`
- `Spark SQL` 临时视图查询
- 窗口函数 `ROW_NUMBER()`

## 5. 具体实现

### 5.1 数据导入

- 使用 `KafkaProducerApp` 向 Kafka 写入电影评分数据
- 使用 `KafkaCollectorApp` 从 Kafka 采集评分事件并落地到 HDFS 原始层
- 使用 `HdfsBootstrapJob` 上传电影基础数据到 HDFS
- 读取 HDFS 中的电影数据和评分数据

### 5.2 数据清洗

- 删除空值
- 删除重复值
- 过滤异常评分
- 提取年份
- 拆分电影类型

### 5.3 RDD分析

- 电影总数统计
- 评分总数统计
- 评分次数 Top10
- 评分分段统计

### 5.4 DataFrame / SQL 分析

- 各电影平均评分
- 各类型电影数量统计
- 各类型平均评分
- 热门电影 Top10
- 高分电影 Top10
- 每种类型评分最高前3电影
- 年份趋势分析

### 5.5 数据导出

- 清洗数据导出到 `HDFS DWD`
- 分析结果导出到 `HDFS ADS`

## 6. 实验结果与分析

- 展示各统计结果
- 对热门电影和高分电影进行解释
- 分析电影类型分布与年份趋势

## 7. 总结与展望

- 总结项目完成情况
- 总结 Hadoop、Kafka、Spark 的协同方式
- 提出可扩展方向，如接入 MySQL、Hive、可视化展示
