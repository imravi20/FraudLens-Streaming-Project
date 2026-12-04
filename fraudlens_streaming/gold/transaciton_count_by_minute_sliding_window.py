from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import *


@dp.table(
name="fraudlens.gold.transaction_count_by_minute_sliding_window"
    ,comment="Count of transactions in 5-minute windows sliding every 1 minute"
    )
def transaction_count_by_minute_sliding_window() -> DataFrame:

    transactions=spark.readStream.table("fraudlens.silver.transaction")

    transactions_with_watermark=transactions.withWatermark("transaction_timestamp", "5 minutes")

    transaction_count_df=transactions_with_watermark.groupBy(
        window("transaction_timestamp","5 minutes","1 minute")
    ).agg(

    count("*").alias("transaction_count")
    ).select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("transaction_count")
    )
    return transaction_count_df