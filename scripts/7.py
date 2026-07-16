from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import Window as W
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("run-pyspark-code").getOrCreate()


def etl(products: DataFrame, sales: DataFrame):
    window = W.partitionBy(F.col("category")).orderBy((F.col("revenue")).desc())
    joined_df = (
        sales.join(products, "product_id", "left")
        .withColumn("rank", F.dense_rank().over(window))
        .select("category", "product_name", "rank", "revenue")
    )
    return joined_df
