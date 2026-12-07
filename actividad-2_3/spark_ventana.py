from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, from_json, round as spark_round, to_timestamp, window
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC_ALERTAS = "alertas-criticas"

ESQUEMA_ALERTA = StructType(
    [
        StructField("sensor_id", StringType(), True),
        StructField("temperatura", DoubleType(), True),
        StructField("timestamp", StringType(), True),
    ]
)


def main() -> None:
    spark = (
        SparkSession.builder.appName("SparkVentanaTemperatura")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    df_kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", TOPIC_ALERTAS)
        .option("startingOffsets", "earliest")
        .load()
    )

    df_eventos = (
        df_kafka.selectExpr("CAST(value AS STRING) AS json_str")
        .select(from_json(col("json_str"), ESQUEMA_ALERTA).alias("data"))
        .select(
            col("data.sensor_id").alias("sensor_id"),
            col("data.temperatura").alias("temperatura"),
            to_timestamp(col("data.timestamp")).alias("timestamp_evento"),
        )
        .filter(
            col("sensor_id").isNotNull()
            & col("temperatura").isNotNull()
            & col("timestamp_evento").isNotNull()
        )
    )

    df_ventana = (
        df_eventos.withWatermark("timestamp_evento", "30 seconds")
        .groupBy(
            window(col("timestamp_evento"), "30 seconds", "10 seconds"),
            col("sensor_id"),
        )
        .agg(spark_round(avg("temperatura"), 2).alias("temp_media"))
    )

    query = (
        df_ventana.writeStream.outputMode("update")
        .format("console")
        .option("truncate", "false")
        .trigger(processingTime="10 seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()