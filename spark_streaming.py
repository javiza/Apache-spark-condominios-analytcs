from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window
from pyspark.sql.types import StructType, StringType, TimestampType, IntegerType
import os


# CONFIGURACIÓN DE SPARK
spark = SparkSession.builder \
    .appName("CondominioStreaming") \
    .config("spark.jars.packages", "org.postgresql:postgresql:42.7.1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# CONFIGURACIÓN DE KAFKA

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")

#LEER DEL TÓPICO REAL DEL BACKEND
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "ingreso_registrado")


# ESQUEMA DEL EVENTO (según lo que envía tu backend)

schema = StructType() \
    .add("id", IntegerType()) \
    .add("nombre", StringType()) \
    .add("rut", StringType()) \
    .add("tipo_visita", StringType()) \
    .add("autorizado_por", StringType()) \
    .add("fecha_hora_ingreso", TimestampType()) \
    .add("patente", StringType()) \
    .add("id_guardia", IntegerType())


# LECTURA DESDE KAFKA

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", KAFKA_TOPIC) \
    .option("startingOffsets", "latest") \
    .load()


# PARSEO DE MENSAJES JSON

parsed = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")


# AGRUPACIÓN POR TIPO DE VISITA (cada 10 minutos)

agg = parsed \
    .withWatermark("fecha_hora_ingreso", "10 minutes") \
    .groupBy(
        window(col("fecha_hora_ingreso"), "10 minutes"),
        col("tipo_visita")
    ) \
    .count() \
    .select(
        col("tipo_visita"),
        col("count").alias("cantidad_ingresos"),
        col("window.start").alias("ventana_inicio"),
        col("window.end").alias("ventana_fin")
    )


# ESCRITURA EN POSTGRESQL (tabla analytics.visitas_tiempo_real)

POSTGRES_URL = "jdbc:postgresql://localhost:5432/condominio6"
POSTGRES_USER = "jona"
POSTGRES_PASS = "1234"
POSTGRES_TABLE = "analytics.visitas_tiempo_real"

query = agg.writeStream \
    .outputMode("update") \
    .foreachBatch(lambda df, _: df.write
        .format("jdbc")
        .option("url", POSTGRES_URL)
        .option("dbtable", POSTGRES_TABLE)
        .option("user", POSTGRES_USER)
        .option("password", POSTGRES_PASS)
        .option("driver", "org.postgresql.Driver")
        .mode("append")
        .save()
    ) \
    .start()

query.awaitTermination()
