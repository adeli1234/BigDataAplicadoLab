from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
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
        SparkSession.builder.appName("SparkConteoAlertas")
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

    df_parsed = (
        df_kafka.selectExpr("CAST(value AS STRING) AS json_str")
        .select(from_json(col("json_str"), ESQUEMA_ALERTA).alias("data"))
        .select("data.*")
        .filter(col("sensor_id").isNotNull())
    )

    df_conteo = df_parsed.groupBy("sensor_id").count()

    query = (
        df_conteo.writeStream.outputMode("complete")
        .format("console")
        .option("truncate", "false")
        .trigger(processingTime="5 seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()