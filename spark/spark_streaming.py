import os
import json
import time

os.environ["HADOOP_HOME"] = r"C:\hadoop"
os.environ["hadoop.home.dir"] = r"C:\hadoop"
os.environ["PATH"] += os.pathsep + r"C:\hadoop\bin"

from kafka import KafkaConsumer
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when
from schema import product_schema


KAFKA_TOPIC = "raw_products"
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
BATCH_DURATION_SECONDS = 5


def create_spark_session():
    spark = (
        SparkSession.builder
        .appName("RealTimeSmartphoneStreaming")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    return spark


def create_kafka_consumer():
    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="spark-microbatch-group",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        consumer_timeout_ms=1000,
    )
    return consumer


def process_batch(spark, records, batch_id):
    if not records:
        print(f"\n===== BATCH {batch_id} =====")
        print("No new data.")
        return

    df = spark.createDataFrame(records, schema=product_schema)

    clean_df = (
        df.withColumn(
            "brand",
            when(col("brand").isNull(), "Unknown").otherwise(col("brand"))
        )
        .withColumn(
            "price",
            when(col("price") < 0, None).otherwise(col("price"))
        )
        .dropna(subset=["product_id", "name", "price"])
    )

    agg_df = (
        clean_df.groupBy("brand")
        .avg("price")
        .withColumnRenamed("avg(price)", "avg_price")
        .orderBy("brand")
    )

    print(f"\n===== BATCH {batch_id} =====")
    agg_df.show(truncate=False)


def main():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    consumer = create_kafka_consumer()

    batch_id = 0
    print("Starting Kafka + Spark micro-batch processing... Press Ctrl+C to stop.")

    try:
        while True:
            batch_records = []
            start_time = time.time()

            while time.time() - start_time < BATCH_DURATION_SECONDS:
                message_pack = consumer.poll(timeout_ms=500)

                for _, messages in message_pack.items():
                    for message in messages:
                        batch_records.append(message.value)

            process_batch(spark, batch_records, batch_id)
            batch_id += 1

    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        consumer.close()
        spark.stop()


if __name__ == "__main__":
    main()