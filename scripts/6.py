from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("run-pyspark-code").getOrCreate()


def etl(social_media: DataFrame):
    social_media = social_media.withColumn("text", F.regexp_replace(F.col("text"), "Python", "PySpark"))
    return social_media
