from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("run-pyspark-code").getOrCreate()


def etl(properties_df: DataFrame, landlords_df: DataFrame):
    # fmt: off
    joined_df = (
        properties_df
        .join(landlords_df, "landlord_id", how="left")
        .withColumn("landlord_name", F.concat_ws(" ", F.col("first_name"), F.col("last_name")))
    )

    result_df = (
        joined_df
        .select("landlord_id", "landlord_name", "rent")
        .groupBy("landlord_id", "landlord_name")
        .agg(
            F.sum("rent").alias("total_rental_income")
        )
    )

    return result_df
