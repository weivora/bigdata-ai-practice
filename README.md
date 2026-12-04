# 大数据与人工智能综合实训

在 VMware 和 CentOS 实训环境中搭建 Hadoop、Spark 与 Hive，编写 MapReduce 程序，使用 PySpark 和 SQL 开展数据查询及统计，并完成机器学习案例运行测试。项目获省级三等奖。

## 可运行案例

| 案例 | 处理流程 | 源码与结果 |
| --- | --- | --- |
| PySpark 成绩与年龄统计 | 从 CSV 读取指定类型的字段，用 Spark SQL 计算记录数、最高分、最低分和平均年龄，用 DataFrame 筛选高分记录，并用窗口函数取每组前两名 | [源码](spark/student-analysis/student_analysis.py) · [样例 CSV](spark/student-analysis/students.csv) · [实跑输出](spark/student-analysis/result.txt) |
| Hadoop MapReduce 最高温度 | Mapper 从固定宽度文本提取年份、温度和质量码，跳过无效记录。Reducer 按年份计算最大值 | [Java 源码](hadoop/mapreduce/MaxTemperature.java) · [Maven 配置](hadoop/mapreduce/pom.xml) · [样例文本](hadoop/mapreduce/weather.txt) · [实跑输出](hadoop/mapreduce/result.tsv) |

PySpark 案例参考下册的 Spark SQL 与开窗函数示例，改用构造的学生成绩数据。MapReduce 案例根据上册 §13.5 的 Java 示例改写，保留固定字段位置和温度质量校验，补充了无效行处理。两份样例数据均为构造数据。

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

## 指导书中的运行截图

下图取自《大数据与人工智能竞赛培训实验指导书》，保留原案例的运行结果。上文链接里的文本是本仓库用新样例数据实际跑出的结果。

| 上册：MapReduce 最高温度案例的输出 | 下册：TensorFlow 手写数字识别 Loss 曲线 |
| --- | --- |
| ![指导书中的最高温度输出](docs/evidence/guide-max-temperature.png) | ![指导书中的手写数字识别训练与验证损失](docs/evidence/guide-mnist-loss.png) |

## 其他实训内容

- VMware 与 CentOS 环境搭建，包含网络、主机名、共享目录和 SSH 密钥登录配置。
- Hadoop 本地、伪分布式与完全分布式部署，包含 HDFS 基础验证；其他 MapReduce 练习包括 WordCount 与数据分类。
- Spark Standalone 搭建，Hive 与 MySQL 建表、导入和基础查询。
- 运行 TensorFlow 手写数字识别和 PySpark 垃圾邮件识别案例。
