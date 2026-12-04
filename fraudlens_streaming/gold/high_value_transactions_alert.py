from pyspark import pipelines as dp
from pyspark.sql.dataframe import DataFrame
from pyspark.sql.functions import col, concat_ws, current_timestamp, lit


@dp.table(
    name="fraudlens.gold.high_value_transactions_alert",
    comment="Alert details where transaciton has been performed with value higher than what is configured by customer",
)
def high_value_transactions_alert() -> DataFrame:

    transactions = spark.readStream.table("fraudlens.silver.transaction")
    customers = spark.read.table("fraudlens.silver.customers")

    joined_df = (
        transactions.join(customers, transactions.customer_id == customers.customer_id, "left")
        .filter(col("amount") > col("transaction_limit"))
        .select(
            concat_ws("-", lit("ALERT"), col("transaction_id")).alias("alert_id"),
            lit("HIGH_VALUE_TRANSACTION").alias("alert_type"),
            current_timestamp().alias("alert_timestamp"),

            transactions.transaction_id,
            transactions.customer_id,
            customers.email.alias("customer_email"),
            concat_ws(" ", col("first_name"), col("last_name")).alias("customer_name"),
            transactions.amount.alias("transaction_amount"),
            customers.transaction_limit,
            transactions.currency,
            transactions.merchant_name,
            transactions.merchant_category,
            transactions.transaction_type,
            transactions.payment_channel,
            transactions.city,
            transactions.country,
            transactions.is_international,
            transactions.transaction_timestamp,
            transactions.status,
        )
    )
    return joined_df