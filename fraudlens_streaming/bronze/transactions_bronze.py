from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *
import json

@dp.table(name="fraudlens.bronze.transaction",comment="Transaction raw stream data ingested by Kafka")
def transaction_bronze():

    # Retrieve Kafka connection details
    kafka_connection_json = dbutils.secrets.get(
        scope="fraudlens-scope",
        key="kafka_connection_details"
    )

    # Parse JSON
    kafka_config = json.loads(kafka_connection_json)

    # Extract Kafka configuration
    bootstrap_servers = kafka_config["bootstrap_servers"]
    api_key = kafka_config["api_key"]
    api_secret = kafka_config["api_secret"]
    topic = kafka_config["topic"]


    # Configure SASL/PLAIN authentication
    jaas_config = (
        f'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule '
        f'required username="{api_key}" password="{api_secret}";'
    )

    streaming_df=spark.readStream.format('kafka')\
            .option("kafka.bootstrap.servers", bootstrap_servers)\
            .option("subscribe", topic)\
            .option("kafka.security.protocol", "SASL_SSL")\
            .option("kafka.sasl.jaas.config", jaas_config)\
            .option("kafka.sasl.mechanism", "PLAIN")\
            .option("startingOffsets","earliest")\
            .load()

    parsed_streaming_df=streaming_df.select(col("key").cast("string"),
            col("value").cast("string"),
            col("topic"),
            col("partition"),
            col("offset"),
            col("timestamp"),
            col("timestampType"),
            current_timestamp().alias("ingestion_timestamp"))


    return parsed_streaming_df;