"""Demonstrate Spark SQL statistics and window functions using synthetic student data."""

import argparse
from pathlib import Path

from pyspark.sql import SparkSession, Window, functions as F


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", nargs="?", default=str(Path(__file__).with_name("students.csv")))
    parser.add_argument("--master", default="local[2]", help="Spark master URL or local mode")
    args = parser.parse_args()

    spark = SparkSession.builder.master(args.master).appName("StudentAnalysis").getOrCreate()
    try:
        students = (
            spark.read.option("header", True)
            .option("mode", "FAILFAST")
            .schema("student_id STRING, cohort STRING, age INT, score INT")
            .csv(args.input)
        )
        students.createOrReplaceTempView("students")
        print("Overall summary")
        spark.sql("""
            SELECT COUNT(*) AS records, MAX(score) AS max_score,
                   MIN(score) AS min_score, ROUND(AVG(age), 2) AS avg_age
            FROM students
        """).show()

        print("Scores of at least 85")
        students.filter(F.col("score") >= 85).orderBy(F.desc("score"), "student_id").show()

        print("Top 2 scores per cohort")
        ranking = Window.partitionBy("cohort").orderBy(F.desc("score"), "student_id")
        students.withColumn("position", F.row_number().over(ranking)).filter(
            F.col("position") <= 2
        ).orderBy("cohort", "position").show()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
