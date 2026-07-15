from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("run-pyspark-code").getOrCreate()


def etl(products_df: DataFrame, orders_df: DataFrame):
    joined_df = orders_df.join(products_df, "product_id", "left")
    return joined_df.groupBy("category").agg(
        F.avg("price").alias("avg_price"), F.count("order_id").alias("total_orders_count")
    )
