from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType, TimestampType

TOPIC = "tcc-eventos-4"
BOOTSTRAP_SERVERS = "kafka:19092"

schema = StructType(
    [
        StructField("event_id", LongType(), True),
        StructField("event_time", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("amount", DoubleType(), True),
    ]
)

spark = SparkSession.builder.appName("TCC-Kafka-Streaming-Basico").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

raw_events = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)

parsed_events = (
    raw_events.selectExpr("CAST(key AS STRING) AS kafka_key", "CAST(value AS STRING) AS json_value")
    .select(
        col("kafka_key"),
        from_json(col("json_value"), schema).alias("event"),
    )
    .select("kafka_key", "event.*")
    .withColumn("event_time", col("event_time").cast(TimestampType()))
)

query = (
    parsed_events.writeStream.outputMode("append")
    .format("console")
    .option("truncate", "false")
    .option("numRows", 40)
    .trigger(processingTime="5 seconds")
    .start()
)

query.awaitTermination()
