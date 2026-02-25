from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp, window, sum as Fsum, when, max as Fmax, current_timestamp, unix_timestamp
from pyspark.sql.types import StructType, StructField, StringType, LongType, MapType

spark = SparkSession.builder.appName("funnel-minute-agg").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

kafka_bootstrap = "redpanda:9092"
topic = "funnel_events"

schema = StructType([
    StructField("event_type", StringType(), True),
    StructField("user_id", LongType(), True),
    StructField("event_time", StringType(), True),
    StructField("meta", MapType(StringType(), StringType()), True),
])

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", kafka_bootstrap)
    .option("subscribe", topic)
    .option("startingOffsets", "latest")
    .load()
)

parsed = raw.select(from_json(col("value").cast("string"), schema).alias("j")).select("j.*")

events = parsed.withColumn("event_ts", to_timestamp(col("event_time"), "yyyy-MM-dd'T'HH:mm:ssX"))

agg1 = (
    events.withWatermark("event_ts", "30 seconds")
    .groupBy(window(col("event_ts"), "1 minute").alias("w"))
    .agg(
        Fsum(when(col("event_type") == "page_view", 1).otherwise(0)).alias("views"),
        Fsum(when(col("event_type") == "add_to_cart", 1).otherwise(0)).alias("carts"),
        Fsum(when(col("event_type") == "purchase", 1).otherwise(0)).alias("purchases"),
        Fmax(col("event_ts")).alias("max_event_time_seen"),
    )
)

out = (
    agg1.withColumn("dt_minute", col("w.start"))
    .withColumn("loaded_time", current_timestamp())
    .withColumn("conversion_rate", when(col("views") > 0, col("purchases") / col("views")).otherwise(0.0))
    .withColumn("lag_seconds", (unix_timestamp(col("loaded_time")) - unix_timestamp(col("max_event_time_seen"))).cast("int"))
    .select("dt_minute", "views", "carts", "purchases", "conversion_rate", "loaded_time", "max_event_time_seen", "lag_seconds")
)

jdbc_url = "jdbc:postgresql://postgres:5432/funnel"

def write_batch(batch_df, batch_id):
    props = {
        "user": "funnel",
        "password": "funnel",
        "driver": "org.postgresql.Driver",
    }
    batch_df.write.format("jdbc").option("url", jdbc_url).option("dbtable", "funnel.funnel_metrics_minute").options(**props).mode("append").save()

q = (
    out.writeStream
    .outputMode("append")
    .foreachBatch(write_batch)
    .option("checkpointLocation", "/opt/spark-checkpoints/funnel_agg")
    .start()
)

q.awaitTermination()
