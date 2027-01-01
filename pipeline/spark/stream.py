import os
from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("trades")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
    )
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

schema = (
    "product_id STRING, trade_id LONG, price STRING, "
    "size STRING, side STRING, time STRING"
)

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    .option("subscribe", "trades_raw")
    .option("startingOffsets", "earliest")
    .load()
)

trades = (
    raw.select(F.from_json(F.col("value").cast("string"), schema).alias("d"))
    .select("d.*")
    .withColumn("price", F.col("price").cast("decimal(18,8)"))
    .withColumn("size", F.col("size").cast("decimal(18,8)"))
    .withColumn("event_time", F.to_timestamp("time"))
    .drop("time")
    .filter("price > 0 AND size > 0 AND event_time IS NOT NULL")
    .withWatermark("event_time", "2 minutes")
    .dropDuplicatesWithinWatermark(["product_id", "trade_id"])
)

candles = (
    trades.groupBy(F.window("event_time", "1 minute"), "product_id")
    .agg(
        F.min_by("price", F.struct("event_time", "trade_id")).alias("open"),
        F.max("price").alias("high"),
        F.min("price").alias("low"),
        F.max_by("price", F.struct("event_time", "trade_id")).alias("close"),
        F.sum("size").alias("volume"),
        F.count("*").alias("trade_count"),
    )
    .select(
        F.col("window.start").alias("minute"),
        "product_id",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "trade_count",
    )
)


def sink(df, name):
    return (
        df.writeStream.format("parquet")
        .outputMode("append")
        .option("path", f"data/{name}")
        .option("checkpointLocation", f"checkpoints/{name}")
        .trigger(processingTime="1 minute")
        .start()
    )


sink(trades, "trades")
sink(candles, "candles")
spark.streams.awaitAnyTermination()
