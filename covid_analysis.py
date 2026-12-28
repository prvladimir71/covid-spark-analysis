from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

spark = SparkSession.builder.appName("CovidAnalysis").config("spark.jars.ivy", "/tmp/.ivy2").getOrCreate()
df = spark.read.option("inferSchema", "true").option("header", "true").csv("/opt/bitnami/spark/covid-data.csv")

# Задача 1
task1 = (
    df.filter((F.col("date") == "2021-03-31") & (F.col("continent").isNotNull()))
    .select(
        F.col("iso_code"),
        F.col("location").alias("country"),
        (F.col("total_cases_per_million") / 10000).alias("percent_sick")
    )
    .orderBy(F.col("percent_sick").desc())
    .limit(15)
)
task1.coalesce(1).write.mode("overwrite").option("header", True).csv("/opt/bitnami/spark/result_task1")

# Задача 2
task2 = (
    df.filter((F.col("date") >= "2021-03-25") & (F.col("date") <= "2021-03-31"))
    .filter(F.col("continent").isNotNull())
    .groupBy("location")
    .agg(F.sum("new_cases").alias("total_new_cases"))
    .withColumnRenamed("location", "country")
    .orderBy(F.col("total_new_cases").desc())
    .limit(10)
)
task2.coalesce(1).write.mode("overwrite").option("header", True).csv("/opt/bitnami/spark/result_task2")

# Задача 3
win = Window.orderBy("date")
df_rus = (
    df.filter(F.col("location") == "Russia")
    .filter((F.col("date") >= "2021-03-25") & (F.col("date") <= "2021-03-31"))
    .select("date", F.col("new_cases").cast("double").alias("new_cases"))
)
task3 = (
    df_rus
    .withColumn("prev_new_cases", F.lag("new_cases").over(win))
    .withColumn("delta", F.col("new_cases") - F.col("prev_new_cases"))
    .select(
        F.col("date").alias("date"),
        F.col("prev_new_cases").alias("new_cases_yesterday"),
        F.col("new_cases").alias("new_cases_today"),
        F.col("delta")
    )
)
task3.coalesce(1).write.mode("overwrite").option("header", True).csv("/opt/bitnami/spark/result_task3")

print("Done")