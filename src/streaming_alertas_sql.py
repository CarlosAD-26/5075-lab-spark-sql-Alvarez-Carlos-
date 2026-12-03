from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Streaming_Alertas_Kafka_SQL_5074")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


df_kafka = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "telemetria-sensores")
    .option("startingOffsets", "latest")
    .load()
)

df_kafka.createOrReplaceTempView("kafka_raw")

df_alertas = spark.sql("""
    WITH eventos_parseados AS (
        SELECT
            from_json(
                CAST(value AS STRING),
                'id_envio STRING, id_ruta STRING, temperatura_c DOUBLE, marca_tiempo TIMESTAMP'
            ) AS data
        FROM kafka_raw
    )
    SELECT
        data.id_envio,
        data.id_ruta,
        data.temperatura_c,
        data.marca_tiempo
    FROM eventos_parseados
    WHERE data.temperatura_c > 8.0
""")

consulta = (
    df_alertas.writeStream
    .outputMode("append")
    .format("parquet")
    .option("path", "hdfs://namenode:9000/datos/alertas_termicas/")
    .option("checkpointLocation", "hdfs://namenode:9000/checkpoints/alertas_termicas/")
    .trigger(processingTime="10 seconds")
    .start()
)

consulta.awaitTermination()