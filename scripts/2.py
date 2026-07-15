from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("run-pyspark-code").getOrCreate()


def etl(customers: DataFrame, orders: DataFrame, products: DataFrame):
    # fmt: off
    joined_df = (
        orders
        .join(other=customers, on="customer_id", how="left")
        .join(other=products, on="product_id", how="left")
        .withColumn("customer_name", F.concat_ws(" ", F.col("first_name"), F.col("last_name")))
    )

    result_df = joined_df.select("category", "customer_name", "email", "order_date", "order_id", "product_name")
    return result_df
