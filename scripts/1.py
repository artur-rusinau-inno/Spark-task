from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("run-pyspark-code").getOrCreate()


def etl(input_df: DataFrame):
    # fmt: off
    return (
        input_df
        .filter(F.col("release_year") >= 2019)
        .filter(F.col("view_count") >= 1_000_000)
)
