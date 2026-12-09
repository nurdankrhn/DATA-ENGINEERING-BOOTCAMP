from pyspark.sql import SparkSession, functions as F
import time

spark = SparkSession.builder.appName("Spark Airflow Example").getOrCreate()

df = spark.range(0, 10000)

df.show(50)

time.sleep(10)

spark.stop()