# 大数据与人工智能综合实训

在 VMware 和 CentOS 实训环境中搭建 Hadoop、Spark 与 Hive，编写 MapReduce 程序，使用 PySpark 和 SQL 开展数据查询及统计，并完成机器学习案例运行测试。项目获省级三等奖。

## 分布式集群部署

实训从 VMware 虚拟机和 CentOS 网络配置开始，统一主机名与主机映射，配置 SSH 密钥登录，再部署 JDK、Hadoop 和 Spark。按本地模式、伪分布式模式、完全分布式模式逐步验证，把代码问题和集群配置问题分开排查。

| 运行模式 | 实训中验证的内容 |
| --- | --- |
| Hadoop 本地模式 | 读写本地文件，先核对 MapReduce 的解析、过滤和聚合结果 |
| Hadoop 伪分布式 | 在一台机器启动 Hadoop 守护进程，验证 HDFS 上传、读取及作业提交 |
| Hadoop 完全分布式 | 配置多台虚拟机的主机名、SSH 与工作节点清单，检查 DataNode 注册、YARN 节点状态和作业输出 |
| Spark Standalone | 配置 Spark Master 和 Worker，检查 Worker 注册、应用提交和执行结果 |

### 节点分工与配置

| 组件 | 分工 | 配置与验证 |
| --- | --- | --- |
| HDFS | NameNode 管理文件及块元数据，DataNode 存放数据块 | 在 `core-site.xml` 配置默认文件系统，在 `hdfs-site.xml` 配置数据目录与副本数，通过 `hdfs dfsadmin -report` 检查活跃数据节点 |
| YARN | ResourceManager 分配集群资源，NodeManager 管理节点上的容器 | 在 `yarn-site.xml` 配置资源管理服务和 MapReduce shuffle 辅助服务，在 `mapred-site.xml` 设置 `mapreduce.framework.name=yarn`，用 `yarn node -list` 查看节点 |
| Spark Standalone | Master 管理可用 Worker 资源，Worker 启动 Executor 执行任务 | 配置 Spark 的 Master 地址和工作节点，检查 Master 界面中的 Worker、可用资源和应用状态 |

工作节点名单以本机 Hadoop 和 Spark 版本对应的 `workers` 或 `slaves` 文件为准。主机名及副本数按实际拓扑设置。HDFS 和 YARN 开始提供服务后，也可用 `jps` 逐节点检查 Java 进程。

### SSH 免密登录

先在各虚拟机配置一致的主机名映射，并确认部署账号可以通过 SSH 访问目标节点。Hadoop 的批量启动脚本使用 SSH 到工作节点启动进程，因此要用**实际执行启停脚本的账号**验证免密登录。

以下用 `hadoop` 账号和示例主机名 `worker1` 演示。已有可用密钥时，可继续使用现有公钥。

```bash
# 在发起远程连接的节点，以部署账号执行
getent hosts worker1
ssh-keygen -t rsa -b 3072
ssh-copy-id -i ~/.ssh/id_rsa.pub hadoop@worker1
ssh -o BatchMode=yes hadoop@worker1 hostname
```

首次连接核对目标主机指纹后再确认。将公钥配置到每个需要远程启停服务的节点，私钥保留在发起连接的机器。若启动脚本也通过 SSH 连接主机自身，用相同方式检查。若出现公钥认证失败，先检查登录账号、部署端选择的密钥、目标端的 `authorized_keys` 文件及其权限。

## 分布式数据处理

### Hadoop 批处理流程

```mermaid
flowchart LR
    A["上传气象记录至 HDFS"] --> B["提交 MapReduce 作业至 YARN"]
    B --> C["Mapper 解析并过滤"]
    C --> D["Shuffle 按年份分组"]
    D --> E["Reducer 聚合并写回 HDFS"]
```

1. **输入与筛选**。Mapper 按固定字段位置提取年份、温度和质量码，跳过缺失值、无效质量码和格式异常的记录。
2. **分组与聚合**。Mapper 输出 `(年份, 温度)`，Shuffle 将同一年份的记录交给同一 Reducer，Reducer 取当年最高温度。
3. **验证结果**。作业结束后，检查 YARN 应用状态、HDFS 输出文件与坏记录计数，再将结果和手工计算值对照。相同的流程也用于 WordCount 等练习，Mapper 输出单词及计数，Reducer 对每个单词求和。

在已启动并配置好 HDFS、YARN 的集群客户端，打包后的示例可按下面的方式提交。先确认当前 HDFS 用户目录可写，并为每次运行选择新的输出目录。

```bash
cd hadoop/mapreduce
hdfs dfsadmin -report
yarn node -list
hdfs dfs -mkdir -p temperature/input
hdfs dfs -put weather.txt temperature/input/
hadoop jar target/max-temperature-1.0.0.jar \
  com.bigdata.parseweather.MaxTemperature \
  temperature/input temperature/output-01
hdfs dfs -cat 'temperature/output-01/part-r-*'
```

### Spark 分布式分析

在 PySpark 实训中使用 RDD 和 DataFrame 处理样本，并用 Spark SQL 验证统计结果。仓库中的成绩案例展示了明确字段类型、分数筛选、全表聚合与组内排名。Spark Standalone 实训中，通过 Master 界面确认 Worker 注册和应用运行情况，再对照终端输出检查任务结果。

仓库中的 [PySpark 输出](spark/student-analysis/result.txt) 与 [MapReduce 输出](hadoop/mapreduce/result.tsv) 来自本地复现。上面的部署步骤和 HDFS 作业命令用于说明集群复现方式。

## 可运行案例

| 案例 | 处理流程 | 源码与结果 |
| --- | --- | --- |
| PySpark 成绩与年龄统计 | 从 CSV 读取指定类型的字段，用 Spark SQL 计算记录数、最高分、最低分和平均年龄，用 DataFrame 筛选高分记录，并用窗口函数取每组前两名 | [源码](spark/student-analysis/student_analysis.py) · [样例 CSV](spark/student-analysis/students.csv) · [实跑输出](spark/student-analysis/result.txt) |
| Hadoop MapReduce 最高温度 | Mapper 从固定宽度文本提取年份、温度和质量码，跳过无效记录。Reducer 按年份计算最大值 | [Java 源码](hadoop/mapreduce/MaxTemperature.java) · [Maven 配置](hadoop/mapreduce/pom.xml) · [样例文本](hadoop/mapreduce/weather.txt) · [实跑输出](hadoop/mapreduce/result.tsv) |

PySpark 案例使用构造的学生成绩数据演示统计查询和组内排名。MapReduce 案例按固定字段位置解析温度记录，包含质量校验和无效行处理。两份样例数据均为构造数据。

### 运行 PySpark

在仓库根目录运行。实测环境为 Python 3.12、JDK 21 与 PySpark 4.0.1。

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r spark/student-analysis/requirements.txt
python spark/student-analysis/student_analysis.py
```

Windows PowerShell 可用 `.\.venv\Scripts\Activate.ps1` 激活环境。样例共有 8 条记录，最高分 95，最低分 67，平均年龄 20.63。

### 运行 MapReduce

Maven 配置默认使用 Hadoop 3.1.3 API。安装 JDK、Maven 和 Hadoop 后，可用 Hadoop 本地模式运行以下命令。输出目录须为新建路径。

```bash
cd hadoop/mapreduce
mvn package
hadoop jar target/max-temperature-1.0.0.jar \
  com.bigdata.parseweather.MaxTemperature \
  "file://$PWD/weather.txt" "file://$PWD/build-output"
cat build-output/part-r-00000
```

输出温度以 **0.1 °C** 为单位，2023、2024、2025 年分别为 26.8 °C、30.1 °C、−2.4 °C。仓库中的输出通过 Java 21 和 Hadoop 3.4.1 本地运行验证。实训中使用 HDFS 时，可把输入和输出替换为相应的 HDFS 路径。

## 案例演示

下方展示最高温度输出格式和手写数字识别的训练曲线。仓库内的实跑结果见上表中的结果文件。

| MapReduce 最高温度输出示例 | TensorFlow 手写数字识别损失曲线示例 |
| --- | --- |
| ![最高温度输出示例](docs/evidence/guide-max-temperature.png) | ![手写数字识别训练与验证损失示例](docs/evidence/guide-mnist-loss.png) |

## 其他实训内容

### VMware 与 CentOS 环境操作

使用 VMware 创建虚拟机并安装 CentOS，配置虚拟机网络、主机名与主机映射。通过 VMware 共享目录在宿主机和虚拟机之间交换文件，通过 Xshell 登录节点执行命令，用 Xftp 上传安装包、配置文件和样例数据。检查主机名能否解析、能否通过远程终端登录，以及上传后的文件路径和权限是否符合预期。

### Hive 与 MySQL 数据操作

- **MySQL**。在 Linux 中配置 MySQL，使用 SQL 创建数据库和数据表、导入样例数据，再通过 `SELECT`、`WHERE` 和 `COUNT(*)` 检查导入记录与查询条件。
- **Hive**。在 Hive Shell 中建表，按输入文件的列顺序设置字段类型和分隔符，导入样例文本。先查少量记录核对字段是否对齐，再进行条件筛选和聚合统计，检查查询输出是否符合输入数据。
- **核对结果**。先用行数确认导入是否完整，再抽查数值列和查询结果，排查字段错位、数据类型或分隔符不一致等问题。

### MapReduce 补充练习

| 练习 | 处理过程 | 结果检查 |
| --- | --- | --- |
| WordCount 词频统计 | Mapper 对每行分词并输出 `(单词, 1)`，Shuffle 按单词分组，Reducer 对每组计数求和 | 选一个重复出现的词，手工数出次数并与输出对照 |
| 数据分类 | 按题目规则解析每条记录并提取类别，使用类别作为输出键，由框架将同类记录分组 | 抽查同类记录的归属，检查类别字段是否读对，核对各组输出 |

这两类练习与上面的最高温度案例共用 MapReduce 的输入、映射、分组和输出流程。词频统计的聚合操作是求和，最高温度统计的聚合操作是取最大值。

### 人工智能案例运行与测试

| 案例 | 实验过程 | 查看内容 |
| --- | --- | --- |
| TensorFlow 手写数字识别 | 配置 Anaconda、TensorFlow 和 OpenCV 环境，运行 MNIST 分类案例。程序将灰度图展平成向量并归一化，用训练数据拟合模型，再对测试样本进行预测 | 对照预测标签和真实数字，观察训练与验证损失曲线 |
| PySpark 垃圾邮件识别 | 运行基于 PySpark 的分类案例，读取带文本与类别标签的 CSV 样本，查看案例对测试记录给出的分类结果 | 检查输入列与标签是否正确读取，对照带标签样本查看分类输出 |
