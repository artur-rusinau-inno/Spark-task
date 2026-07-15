from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("run-pyspark-code").getOrCreate()


def etl(input_df: DataFrame):
    # fmt: off
    anonymized_df = (
        input_df
        .select( 
            F.regexp_replace(F.col("phone").cast("string"), r"[0-9]{6}", "******").alias("anon_phone"),
            F.split_part(F.col("email"), F.lit("@"), F.lit(2)).alias("email_domain"),
            F.col("user_id")
        )
    )
    return anonymized_df
