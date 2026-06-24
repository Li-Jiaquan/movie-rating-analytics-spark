# 基于 Spark 的电影评分数据分析系统

## 项目定位

本项目是《基于Spark的大数据开发》课程设计的完整实现版本，主题为“电影评分数据分析”。项目不再停留在本地 CSV 演示，而是升级为一套更接近真实业务场景的大数据处理系统，形成了从真实站点采集、MySQL 存储、Kafka 消息采集、HDFS 分层落地、Spark 流批处理到 Dashboard 展示的完整链路。

当前版本的核心特点如下：

- 数据来源更真实：电影基础信息和聚合评分来自真实评分网站采集
- 数据存储更规范：源数据进入 MySQL，不再以 CSV 作为主存储
- 数据规模更大：评分事件规模达到 `120000` 条，满足 `10w+` 要求
- 技术链路更完整：覆盖爬虫、MySQL、Kafka、HDFS、YARN、Spark、可视化
- 答辩展示更清晰：同时提供技术报告、自动化脚本和本地看板

这份文档既可作为开发与运行手册，也可以直接作为答辩 PPT 的内容提纲来源。

## 项目目标

本项目围绕课程大纲，完成以下任务：

1. 构建一个包含数据采集、数据存储、数据清洗、数据分析、结果展示的完整系统
2. 使用 Spark Core、Spark SQL、Structured Streaming 完成流批一体处理
3. 将课程要求中的 `RDD`、`DataFrame`、`Dataset`、`SparkSession`、窗口函数、数据导入导出等知识点落实到实际代码
4. 用真实站点数据增强作业的业务真实性
5. 用 MySQL 和 `10w+` 数据规模满足新增课程要求

## 项目背景与意义

电影评分是典型的互联网内容数据场景，天然适合做用户行为分析、热度统计、类型分析和趋势分析。本项目以电影评分为主题，原因如下：

- 数据结构清晰，包含电影基础信息和评分行为两类数据
- 易于体现结构化分析、聚合统计、窗口函数和趋势分析
- 可模拟真实业务中的“业务库 -> 消息队列 -> 实时落地 -> 离线分析 -> 前端展示”流程
- 可与课程中的 Spark 流处理、批处理、SQL 分析知识点高度对应

因此，本项目既满足课程作业要求，也具备较好的工程完整性和展示效果。

## 整体架构

系统总体架构如下：

```text
真实评分网站
    |
    v
Python 爬虫
    |
    v
MySQL(site_movie_source / movies / rating_events)
    |
    v
KafkaProducerApp -> Kafka Topic(movie_ratings) <- ZooKeeper
    |
    v
KafkaCollectorApp -> Spark Structured Streaming -> HDFS ODS
    |
    v
MainApp -> 数据清洗 -> HDFS DWD -> RDD / Spark SQL 分析 -> HDFS ADS
    |
    v
Dashboard 同步 -> dashboard.json -> 本地网页展示
```

### 各层职责

- 真实站点采集层：负责从评分网站抓取电影聚合评分数据
- MySQL 源数据层：负责保存站点原始数据、标准化电影表和评分事件表
- Kafka 消息层：负责承接评分事件流，实现事件化采集
- HDFS 存储层：负责 ODS、DWD、ADS 三层存储
- Spark Streaming 层：负责将 Kafka 中的评分流落地到 HDFS ODS
- Spark 批处理层：负责清洗、统计、分析和结果导出
- Dashboard 展示层：负责同步 ADS 结果并在网页中展示

## 业务逻辑与数据流

项目核心数据流如下：

1. 爬虫从真实评分网站抓取电影聚合信息
2. 采集结果写入 MySQL 的 `site_movie_source`、`movies`、`rating_events`
3. `KafkaProducerApp` 从 MySQL 读取评分事件并发送到 Kafka Topic `movie_ratings`
4. `KafkaCollectorApp` 订阅 Kafka Topic，通过 Structured Streaming 将评分事件落地到 `HDFS ODS`
5. `HdfsBootstrapJob` 或 `DataImportJob` 将电影基础数据写入 `HDFS ODS`
6. `MainApp` 调用 `DataCleanJob` 对 ODS 数据进行清洗，输出到 `DWD`
7. `MainApp` 再调用 `RddAnalysisJob` 和 `SqlAnalysisJob` 完成统计分析，输出到 `ADS`
8. `dashboard/sync-dashboard-data.ps1` 把 ADS 结果同步回宿主机
9. `generate-dashboard-json.ps1` 汇总 ADS CSV，生成前端使用的 `dashboard.json`
10. `start-dashboard-server.js` 启动本地服务，在浏览器展示最终结果

## 真实数据与 10w+ 数据说明

答辩时最容易被问到的问题之一是：“10 万条数据是不是全部来自爬虫？”

准确答案如下：

- 真实爬虫直接采集的是电影聚合数据，不是逐条用户评分明细
- 当前项目先真实采集约 `250` 部电影的名称、年份、地区、类型、站点评分、评分人数、详情页链接等信息
- 然后基于真实聚合评分，在 MySQL 中规则化生成 `120000` 条评分事件
- 最终由 Spark 对这 `120000` 条评分事件进行流批分析

推荐答辩表述：

> 电影基础信息与聚合评分来自真实网站采集，评分事件数据基于真实聚合评分规则化生成，并统一存入 MySQL，再接入 Kafka、HDFS 和 Spark 主链路，用于完成 10w+ 规模的数据处理实验。

这样表述真实、严谨，也能清楚说明为什么系统既有真实来源，又有大规模事件数据。

## 课程知识点覆盖

本项目与课程大纲中的核心知识点对应关系如下：

### 1. SparkSession

- 作为 Spark 程序统一入口
- 在 [SparkUtils.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/util/SparkUtils.scala) 中统一封装
- 支持 `local[*]` 与 `yarn` 两种运行模式

### 2. RDD

- 在 [RddAnalysisJob.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/job/RddAnalysisJob.scala) 中完成基础统计
- 体现 `map`、`filter`、`reduceByKey`、`sortBy`、`count` 等经典操作
- 对应分析包括：
  - 电影总数
  - 评分总数
  - 评分分桶统计
  - 评分次数 Top10

### 3. DataFrame / Dataset

- 在 [DataCleanJob.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/job/DataCleanJob.scala) 与 [SqlAnalysisJob.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/job/SqlAnalysisJob.scala) 中使用
- 用于结构化数据清洗、类型转换、聚合分析和结果输出

### 4. Spark SQL

- 通过 `createOrReplaceTempView` 和 `spark.sql(...)` 执行 SQL 分析
- 对应分析包括：
  - 各电影平均评分
  - 热门电影 Top10
  - 高分电影 Top10
  - 类型平均评分
  - 年份趋势
  - 日期趋势

### 5. 窗口函数

- 在 [SqlAnalysisJob.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/job/SqlAnalysisJob.scala) 中使用 `row_number()`
- 实现“各类型评分前 3 电影”的分组排行

### 6. Structured Streaming

- 在 [KafkaCollectJob.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/job/KafkaCollectJob.scala) 中实现
- 通过 `readStream.format("kafka")` 从 Kafka 读取数据
- 通过 `writeStream` 将结果持续写入 HDFS ODS
- 使用 checkpoint 实现流式任务恢复

### 7. Kafka

- 通过 [KafkaProducerApp.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/KafkaProducerApp.scala) 和 [KafkaMovieProducer.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/job/KafkaMovieProducer.scala) 从 MySQL 向 Kafka 发数
- Kafka Topic 为 `movie_ratings`

### 8. HDFS

- 作为分布式存储层，承接 ODS、DWD、ADS
- 对应路径由 [ClusterConfig.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/util/ClusterConfig.scala) 统一配置

### 9. YARN

- 作为 Spark 运行时的资源管理器
- 当前项目通过 `spark-submit --master yarn` 提交作业运行

### 10. 数据导入与导出

- 导入：MySQL -> Kafka / HDFS
- 导出：Spark 分析结果 -> HDFS ADS -> 本地 Dashboard

### 11. WatermarkUtil

- 在 [WatermarkUtil.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/util/WatermarkUtil.scala) 中实现
- 用于输出“学号 + 姓名 + 时间”课程防伪水印

## 技术栈

### 后端与大数据组件

- Scala `2.12.18`
- Spark `3.5.8`
- Hadoop `3.4.1`
- Kafka `3.6.2` 客户端
- MySQL Connector/J `8.4.0`

依赖定义见 [build.sbt](file:///d:/spark大作业/SparkMovieDesign/build.sbt)。

### Python 采集侧

- Python `3.12`
- `requests`
- `beautifulsoup4`
- `mysql-connector-python`

### 展示层

- HTML
- CSS
- JavaScript
- Node.js 静态服务
- PowerShell 自动化同步脚本

## 项目目录结构

```text
SparkMovieDesign/
├─ build.sbt
├─ README.md
├─ data/
│  └─ raw/
├─ mysql/
│  └─ init_movie_db.sql
├─ report/
│  ├─ project-technical-summary.txt
│  └─ report-outline.md
├─ scripts/
│  ├─ cluster-control-remote.ps1
│  ├─ rerun-pipeline-remote.ps1
│  └─ vm/
│     ├─ cluster-control.sh
│     └─ rerun-pipeline.sh
├─ spider/
│  ├─ fetch_douban_top250.py
│  ├─ load_douban_to_mysql.py
│  ├─ convert_site_data_to_pipeline.py
│  ├─ output/
│  └─ requirements.txt
├─ src/main/scala/
│  ├─ entity/
│  ├─ job/
│  ├─ util/
│  ├─ KafkaCollectorApp.scala
│  ├─ KafkaProducerApp.scala
│  └─ MainApp.scala
└─ dashboard/
   ├─ index.html
   ├─ assets/
   ├─ data/
   ├─ sync-dashboard-data.ps1
   ├─ generate-dashboard-json.ps1
   └─ start-dashboard-server.js
```

## 核心模块说明

### 入口程序

- [KafkaCollectorApp.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/KafkaCollectorApp.scala)
  - 启动流处理采集任务
  - 从 Kafka 读取评分事件并写入 ODS

- [KafkaProducerApp.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/KafkaProducerApp.scala)
  - 从 MySQL 读取评分事件并发送到 Kafka

- [MainApp.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/MainApp.scala)
  - 串联数据导入、清洗、RDD 分析、SQL 分析和导出

### 业务处理模块

- [DataImportJob.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/job/DataImportJob.scala)
  - 负责数据读取和导入逻辑

- [HdfsBootstrapJob.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/job/HdfsBootstrapJob.scala)
  - 负责电影基础数据向 HDFS ODS 补齐

- [DataCleanJob.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/job/DataCleanJob.scala)
  - 负责空值过滤、去重、类型转换、年份提取、类型标准化

- [RddAnalysisJob.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/job/RddAnalysisJob.scala)
  - 负责 Spark Core 基础统计分析

- [SqlAnalysisJob.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/job/SqlAnalysisJob.scala)
  - 负责结构化分析和窗口函数分析

- [DataExportJob.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/job/DataExportJob.scala)
  - 负责分析结果输出

### 配置与工具模块

- [ClusterConfig.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/util/ClusterConfig.scala)
- [KafkaConfig.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/util/KafkaConfig.scala)
- [MySqlConfig.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/util/MySqlConfig.scala)
- [SparkUtils.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/util/SparkUtils.scala)
- [StorageUtils.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/util/StorageUtils.scala)
- [WatermarkUtil.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/util/WatermarkUtil.scala)

## MySQL 设计

当前项目使用 MySQL 作为源数据存储，主要包含 3 张核心表：

### 1. `site_movie_source`

- 保存真实站点采集下来的原始聚合数据
- 用于证明数据来源真实

### 2. `movies`

- 保存标准化后的电影信息
- 主要字段包括：
  - `movieId`
  - `title`
  - `genres`

### 3. `rating_events`

- 保存评分事件明细
- 主要字段包括：
  - `userId`
  - `movieId`
  - `rating`
  - `timestamp`

MySQL 的作用包括：

- 满足“采集源不能使用 CSV 存放”的新增要求
- 解耦采集层和计算层
- 为 JDBC 读取、校验、扩展提供基础

## HDFS 分层设计

项目采用经典数仓三层结构：

### ODS 层

- 保存原始落地数据
- 主要路径：
  - `/movie/ods/movies`
  - `/movie/ods/ratings_stream`

### DWD 层

- 保存清洗后的明细数据
- 主要路径：
  - `/movie/dwd/movies_clean`
  - `/movie/dwd/ratings_clean`

### ADS 层

- 保存面向分析展示的汇总结果
- 主要路径：
  - `/movie/ads/rdd_movie_count`
  - `/movie/ads/rdd_rating_count`
  - `/movie/ads/rdd_rating_bucket`
  - `/movie/ads/sql_hot_movie_top10`
  - `/movie/ads/sql_high_score_movie_top10`
  - `/movie/ads/sql_genre_avg_rating`
  - `/movie/ads/sql_genre_top3`
  - `/movie/ads/sql_year_trend`
  - `/movie/ads/sql_daily_rating_trend`

分层设计的意义：

- 让原始数据、清洗数据、结果数据职责清晰
- 便于重跑、调试和扩展
- 答辩时更容易讲清楚数据流向

## 分析指标设计

当前项目已经实现以下分析结果：

### 基础指标

- 电影总数
- 评分总数
- 热门电影 Top10
- 高分电影 Top10

### 类型与结构分析

- 各类型平均评分
- 各类型电影数量
- 各类型评分前 3 电影

### 趋势分析

- 上映年份趋势
- 按日期评分趋势

### 分布分析

- 评分分桶统计
- 评分次数 Top10

这些指标既能体现课程知识点，也适合做可视化展示。

## 运行环境

### 宿主机

- Windows
- 负责本地开发、脚本执行、Dashboard 展示

### 虚拟机

- Linux
- 负责运行 MySQL、ZooKeeper、Kafka、Hadoop、YARN、Spark 作业

### 当前运行模式

- 当前项目实际运行于单节点可运行版集群
- Spark 作业运行在 YARN 上
- Kafka、ZooKeeper、HDFS、MySQL 部署在同一台虚拟机

如果后续扩展为真分布式，可进一步把当前单节点架构迁移到多虚拟机多节点方案。

## 安装与依赖

### Java / Scala / sbt

需要安装：

- JDK `8/11/17`
- Scala `2.12`
- sbt

### Python

爬虫和 MySQL 入库脚本需要 Python 运行环境。

安装依赖：

```bash
cd spider
python -m pip install -r requirements.txt
```

### 大数据环境

需要具备：

- Hadoop
- YARN
- ZooKeeper
- Kafka
- MySQL
- Spark

## 关键配置

### Kafka 配置

配置文件：[KafkaConfig.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/util/KafkaConfig.scala)

常见配置项：

```scala
zookeeperConnect = "192.168.153.129:2181"
bootstrapServers = "192.168.153.129:9092"
topic = "movie_ratings"
```

### Hadoop / Spark 配置

配置文件：[ClusterConfig.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/util/ClusterConfig.scala)

常见配置项：

```scala
runMode = "yarn"
hdfsUri = "hdfs://192.168.153.129:9000"
resourceManagerHost = "192.168.153.129:8032"
```

### MySQL 配置

配置文件：[MySqlConfig.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/util/MySqlConfig.scala)

默认连接参数：

```text
MYSQL_HOST=127.0.0.1
MYSQL_PORT=3306
MYSQL_DATABASE=spark_movie
MYSQL_USER=spark
MYSQL_PASSWORD=1234
```

### 个人信息配置

课程防伪水印需要填写姓名和学号，相关入口在：

- [KafkaCollectorApp.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/KafkaCollectorApp.scala)
- [KafkaProducerApp.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/KafkaProducerApp.scala)
- [MainApp.scala](file:///d:/spark大作业/SparkMovieDesign/src/main/scala/MainApp.scala)

## 真实站点采集说明

### 采集脚本

- [fetch_douban_top250.py](file:///d:/spark大作业/SparkMovieDesign/spider/fetch_douban_top250.py)
  - 抓取豆瓣 Top250 页面中的电影聚合信息

- [load_douban_to_mysql.py](file:///d:/spark大作业/SparkMovieDesign/spider/load_douban_to_mysql.py)
  - 抓取真实数据并直接写入 MySQL
  - 同时生成 `10w+` 评分事件

- [convert_site_data_to_pipeline.py](file:///d:/spark大作业/SparkMovieDesign/spider/convert_site_data_to_pipeline.py)
  - 旧版 CSV 兼容脚本
  - 当前 MySQL 主方案中一般不再作为默认入口

### 抓取字段

采集字段包括：

- `title`
- `year`
- `region`
- `genres`
- `douban_rating`
- `rating_count`
- `detail_url`
- `fetched_at`

### 运行示例

```bash
cd spider
python load_douban_to_mysql.py \
  --host 192.168.153.129 \
  --port 3306 \
  --user spark \
  --password 1234 \
  --database spark_movie \
  --target-rating-count 120000
```

## 编译与打包

### 本地编译

```bash
cd D:\spark大作业\SparkMovieDesign
sbt compile
```

### 本地打包

```bash
sbt package
```

生成的 jar 默认位于：

```text
target/scala-2.12/sparkmoviedesign_2.12-0.1.0.jar
```

## 手动运行流程

这是最标准、最适合答辩讲解的运行流程。

### 第一步：启动基础服务

启动：

- MySQL
- ZooKeeper
- Kafka
- HDFS
- YARN

### 第二步：执行真实数据入库

运行 [load_douban_to_mysql.py](file:///d:/spark大作业/SparkMovieDesign/spider/load_douban_to_mysql.py)，把真实采集数据写入 MySQL

### 第三步：启动流式采集

```bash
spark-submit \
  --class KafkaCollectorApp \
  --master yarn \
  --deploy-mode client \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.8 \
  /home/hadoop/course-design/sparkmoviedesign_2.12-0.1.0.jar
```

### 第四步：发送评分事件

```bash
spark-submit \
  --class KafkaProducerApp \
  --master yarn \
  --deploy-mode client \
  --packages com.mysql:mysql-connector-j:8.4.0,org.apache.kafka:kafka-clients:3.6.2 \
  /home/hadoop/course-design/sparkmoviedesign_2.12-0.1.0.jar
```

### 第五步：运行批处理分析

```bash
spark-submit \
  --class MainApp \
  --master yarn \
  --deploy-mode client \
  --packages com.mysql:mysql-connector-j:8.4.0 \
  /home/hadoop/course-design/sparkmoviedesign_2.12-0.1.0.jar
```

### 第六步：同步并展示 Dashboard

```powershell
cd D:\spark大作业\SparkMovieDesign\dashboard
.\sync-dashboard-data.ps1
node .\start-dashboard-server.js
```

浏览器访问：

```text
http://localhost:8080
```

## 自动化脚本

### 集群启停脚本

用于启动、停止、重启和查看集群状态。

- 虚拟机脚本：[cluster-control.sh](file:///d:/spark大作业/SparkMovieDesign/scripts/vm/cluster-control.sh)
- 宿主机脚本：[cluster-control-remote.ps1](file:///d:/spark大作业/SparkMovieDesign/scripts/cluster-control-remote.ps1)

宿主机使用示例：

```powershell
cd D:\spark大作业\SparkMovieDesign
.\scripts\cluster-control-remote.ps1 -Action status
.\scripts\cluster-control-remote.ps1 -Action start
.\scripts\cluster-control-remote.ps1 -Action stop
.\scripts\cluster-control-remote.ps1 -Action restart
```

### 一键全链路重跑脚本

用于在修改 MySQL 数据后快速重跑整条链路。

- 虚拟机脚本：[rerun-pipeline.sh](file:///d:/spark大作业/SparkMovieDesign/scripts/vm/rerun-pipeline.sh)
- 宿主机脚本：[rerun-pipeline-remote.ps1](file:///d:/spark大作业/SparkMovieDesign/scripts/rerun-pipeline-remote.ps1)

宿主机使用示例：

```powershell
cd D:\spark大作业\SparkMovieDesign
.\scripts\rerun-pipeline-remote.ps1
```

该脚本默认会：

1. 启动集群服务
2. 清理旧 YARN 应用
3. 重建 Kafka Topic
4. 清理旧 ODS / DWD / ADS / checkpoint
5. 启动 KafkaCollectorApp
6. 运行 KafkaProducerApp
7. 等待 ODS 落地完成
8. 停止 Collector
9. 运行 MainApp
10. 同步 Dashboard
11. 自动启动本地网页服务并输出 `http://localhost:8080`

## Dashboard 展示

Dashboard 目录位于 [dashboard](file:///d:/spark大作业/SparkMovieDesign/dashboard)。

主要文件：

- [index.html](file:///d:/spark大作业/SparkMovieDesign/dashboard/index.html)
- [app.js](file:///d:/spark大作业/SparkMovieDesign/dashboard/assets/app.js)
- [style.css](file:///d:/spark大作业/SparkMovieDesign/dashboard/assets/style.css)
- [dashboard.json](file:///d:/spark大作业/SparkMovieDesign/dashboard/data/dashboard.json)
- [sync-dashboard-data.ps1](file:///d:/spark大作业/SparkMovieDesign/dashboard/sync-dashboard-data.ps1)
- [generate-dashboard-json.ps1](file:///d:/spark大作业/SparkMovieDesign/dashboard/generate-dashboard-json.ps1)
- [start-dashboard-server.js](file:///d:/spark大作业/SparkMovieDesign/dashboard/start-dashboard-server.js)

当前看板展示内容包括：

- 电影总数
- 评分总数
- 最热门电影
- 最高均分电影
- 热门电影 Top10
- 高分电影 Top10
- 类型平均评分
- 评分分桶统计
- 上映年份趋势
- 评分时间趋势
- 各类型前 3 电影

## 当前实验结果

当前已完成的代表性结果包括：

- `movies = 250`
- `rating_events = 120000`
- 电影总数统计结果为 `250`
- Dashboard 可正常展示最新 ADS 结果
- 最热门电影为 `蝙蝠侠：黑暗骑士 (2008)`
- 最高均分电影为 `控方证人 (1957)`

这些结果已经足够支撑课程答辩展示。

## 常见问题与解决办法

### 1. 为什么 10 万条不是全部直接爬下来的？

因为真实站点公开页面通常提供的是聚合评分，不是完整逐条评分明细。当前系统采用“真实采集 + 规则扩增”的方式，在保证来源真实的前提下满足 `10w+` 规模要求。

### 2. 为什么使用 MySQL？

因为课程新增要求规定采集源不能使用 CSV 存放。MySQL 作为源数据存储，能让采集、事件生成、Kafka 发数和 Spark 分析解耦。

### 3. 为什么要分 ODS、DWD、ADS？

这是典型的数据仓库分层设计，便于管理原始数据、清洗明细和分析结果，也方便答辩时讲清楚数据流。

### 4. 为什么批处理有时会在 YARN 中长期 `ACCEPTED`？

因为单节点 YARN 资源紧张，流式任务占用资源后，批处理作业可能等待资源。解决方式是先让 Collector 落地完 ODS，再停止 Collector，释放资源后运行 MainApp。

### 5. 为什么网页直接打开有时显示不全？

因为页面依赖 `fetch` 读取本地 JSON。解决方式是启动本地 Node 静态服务，访问 `http://localhost:8080`。

## 答辩 PPT 建议结构

这部分内容可以直接作为答辩 PPT 的目录。

### 第 1 页：项目背景与选题意义

- 为什么选择电影评分分析
- 为什么需要真实数据和大数据链路

### 第 2 页：项目目标

- 数据采集
- 数据清洗
- 数据分析
- 数据展示
- 满足课程大纲和新增要求

### 第 3 页：总体架构图

- 爬虫
- MySQL
- Kafka
- HDFS
- Spark Streaming
- Spark SQL / RDD
- Dashboard

### 第 4 页：数据流过程

- 真实站点 -> MySQL -> Kafka -> ODS -> DWD -> ADS -> Dashboard

### 第 5 页：核心知识点映射

- SparkSession
- RDD
- DataFrame / Dataset
- Spark SQL
- 窗口函数
- Structured Streaming
- Kafka
- HDFS
- YARN

### 第 6 页：MySQL 与 10w+ 数据设计

- 为什么源数据改成 MySQL
- 为什么要构造 10w+ 评分事件
- 如何保证“真实来源 + 可运行规模”

### 第 7 页：分析结果展示

- 热门电影 Top10
- 高分电影 Top10
- 类型平均评分
- 趋势图

### 第 8 页：系统演示

- 一键重跑脚本
- Dashboard 页面
- HDFS ADS 结果

### 第 9 页：问题与优化

- 单节点资源限制
- Kafka 依赖问题
- PowerShell 编码问题
- 真分布式扩展方案

### 第 10 页：总结

- 项目完成度
- 技术收获
- 后续可扩展方向

## 答辩时可以直接说的话

下面这段话可以直接作为开场总结：

> 本项目以电影评分数据分析为主题，基于 Spark 构建了一套完整的大数据处理系统。系统首先通过 Python 爬虫采集真实评分网站的电影聚合信息，并将源数据存入 MySQL；然后通过 KafkaProducerApp 将评分事件发送到 Kafka，由 Spark Structured Streaming 落地到 HDFS ODS 层；接着使用 Spark 完成数据清洗、RDD 分析和 Spark SQL 分析，并将结果写入 DWD 和 ADS；最后通过本地 Dashboard 对结果进行可视化展示。项目当前共处理 250 部电影和 120000 条评分事件，满足了课程关于数据采集、数据清洗、数据分析、数据导入导出和可视化展示的综合要求。

## 项目总结

本项目已经从课程示例级作业升级为一套较完整的工程化系统，主要成果如下：

- 完成真实站点数据采集
- 完成 MySQL 源数据存储改造
- 完成 `10w+` 评分事件链路构建
- 完成 Kafka -> HDFS -> Spark 流批一体处理
- 完成 ODS / DWD / ADS 分层分析
- 完成可视化看板和自动化脚本

如果用于课程答辩，本 README 已经可以作为你的主讲文档和 PPT 提纲基础。再配合 [project-technical-summary.txt](file:///d:/spark大作业/SparkMovieDesign/report/project-technical-summary.txt) 与 Dashboard 页面，就可以形成一套完整的展示材料。
