import time
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, window, avg, round as spark_round
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

spark = SparkSession.builder \
    .appName("KafkaAlertasVentana") \
    .config("spark.sql.shuffle.partitions", "2") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

esquema = StructType([
    StructField("sensor_id", StringType(), True),
    StructField("temperatura", DoubleType(), True),
    StructField("nivel", StringType(), True),
    StructField("timestamp", StringType(), True)
])

df_kafka = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "127.0.0.1:9092") \
    .option("subscribe", "alertas-criticas") \
    .option("startingOffsets", "earliest") \
    .load()

df_eventos = df_kafka.selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json(col("json_str"), esquema).alias("data")) \
    .select("data.*") \
    .withColumn("event_time", to_timestamp(col("timestamp")))

ventana_media = df_eventos \
    .withWatermark("event_time", "30 seconds") \
    .groupBy(
        window(col("event_time"), "30 seconds", "10 seconds"),
        col("sensor_id")
    ) \
    .agg(spark_round(avg("temperatura"), 2).alias("temp_media"))

query = ventana_media.writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="10 seconds") \
    .start()

# Esperar hasta que procese al menos 3 batches (ventana inicial + actualizaciones)
while len(query.recentProgress) < 3:
    time.sleep(2)

query.stop()
