# 大数据与人工智能综合实训

基于 VMware 和 CentOS 搭建 Hadoop、Spark、Hive 实训环境，编写 MapReduce 批处理程序，使用 PySpark 和 SQL 完成数据查询及统计，并验证两个机器学习案例。项目获省级三等奖。

## 重点案例

| 案例 | 实训中完成的工作 | 可提供的复现材料 |
| --- | --- | --- |
| PySpark 成绩与年龄统计 | 使用 RDD、DataFrame 和 Spark SQL 完成记录计数、条件查询、成绩最高值与最低值统计、平均年龄计算 | 样例 CSV、PySpark 脚本、运行命令与查询结果 |
| Java MapReduce 最高温度统计 | 用 Maven 管理依赖和打包，读取温度记录，按键分组并聚合最高温度，检查作业输出 | Java 源码、`pom.xml`、样例输入、作业提交命令与 HDFS 输出 |
| Hive / MySQL 数据操作 | 配置实训环境，使用 SQL 和 Hive Shell 完成建表、数据导入和查询 | 建表及查询脚本、样例数据和查询结果 |
| 手写数字与垃圾邮件识别 | 在 Anaconda、TensorFlow 和 OpenCV 环境运行手写数字识别程序，并测试基于 PySpark 的垃圾邮件识别案例 | 案例来源、依赖说明、测试输入与实际输出 |

Hadoop 批处理实训还包含 WordCount 词频统计和数据分类。它们可与最高温度案例使用同一套说明格式，分别记录输入、执行命令和输出。

## 环境搭建与验证

| 环境 | 配置内容 | 可提供的验证记录 |
| --- | --- | --- |
| VMware / CentOS | 虚拟机、主机名和网络、共享目录、SSH 密钥登录、Xshell 和 Xftp | 脱敏后的节点角色与连通性记录 |
| Hadoop / HDFS / YARN | 本地、伪分布式和完全分布式环境，JDK 和环境变量配置，HDFS 基础功能验证 | HDFS 文件读写记录、集群服务或作业界面 |
| Spark Standalone | Spark 集群搭建和 PySpark 启动配置 | Spark 应用执行记录和实际查询输出 |
| Hive / MySQL | 安装配置、建表、导入与查询 | Hive Shell 或 SQL 客户端输出 |

## 拟整理的仓库结构

| 目录 | 内容 |
| --- | --- |
| `spark/student-analysis/` | 成绩与年龄统计脚本、样例数据和运行输出 |
| `hadoop/mapreduce/` | 最高温度、WordCount、数据分类源码和 Maven 配置 |
| `hive/` | Hive 建表、导入、查询脚本与样例输出 |
| `ml-demos/` | 手写数字和垃圾邮件识别的案例来源、运行记录与依赖说明 |
| `docs/cluster/` | 节点角色、版本、部署步骤和脱敏配置 |
| `docs/evidence/` | 运行截图与可公开的获奖记录 |

每个案例的运行说明记录实际使用的版本、启动或提交命令、输入字段及输出含义。若使用重新编写的脚本或构造的示例数据，在案例说明中标明「复现版」或「示例数据」。

## 实训资料

《大数据与人工智能竞赛培训实验指导书》上册包含 Hadoop 运行模式、HDFS API、Spark Standalone 和 MapReduce 实验。下册包含 SQL、Hive、SparkOnHive、Python 环境及 TensorFlow 手写数字识别等章节。本仓库按个人实训经历整理代码、配置说明、运行结果和获奖记录。
