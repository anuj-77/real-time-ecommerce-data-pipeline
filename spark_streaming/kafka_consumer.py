import os

os.environ["HADOOP_HOME"] = "C:\\hadoop"
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp
from pyspark.sql.types import StructType, StringType, DoubleType, IntegerType


spark = (
    SparkSession.builder.appName("EcommerceKafkaConsumer")
    .master("local[*]")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Schema matching your producer.py exactly
schema = (
    StructType()
    .add("order_id", StringType())
    .add("customer_id", StringType())
    .add("product_id", StringType())
    .add("amount", DoubleType())
    .add("quantity", IntegerType())
    .add("payment_method", StringType())
    .add("order_status", StringType())
    .add("event_ts", StringType())
    .add("ingested_at", StringType())
)

# Read from Kafka
raw_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "orders")
    .option("startingOffsets", "earliest")
    .load()
)

# Parse JSON
parsed_df = raw_df.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

# Clean
cleaned_df = (
    parsed_df.filter(col("order_id").isNotNull())
    .filter(col("amount") > 0)
    .withColumn("event_ts", to_timestamp("event_ts"))
)

debug_query = (
    cleaned_df.writeStream
    .format("console")
    .outputMode("append")
    .start()
)

# Write to data/raw/orders/ as Parquet
query = (
    cleaned_df.writeStream.format("parquet")
    .option("path", "data/raw/orders/")
    .option("checkpointLocation", "data/checkpoints/orders/")
    .outputMode("append")
    .trigger(processingTime="30 seconds")
    .start()
)

print("Consumer running — writing to data/raw/orders/")
print("Press Ctrl+C to stop")
query.awaitTermination()
