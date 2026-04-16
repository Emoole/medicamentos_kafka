from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, count, window, desc
from pyspark.sql.types import StructType, StructField, StringType, LongType

spark = SparkSession.builder \
    .appName("StreamingMedicamentos") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("producto", StringType()),
    StructField("titular", StringType()),
    StructField("estadocum", StringType()),
    StructField("viaadministracion", StringType()),
    StructField("formafarmaceutica", StringType()),
    StructField("principioactivo", StringType()),
    StructField("modalidad", StringType()),
    StructField("timestamp", LongType())
])

# Leer desde Kafka
df = spark.readStream.format('kafka') \
    .option('kafka.bootstrap.servers', 'localhost:9092') \
    .option('subscribe', 'medicamentos_stream') \
    .option('startingOffsets', 'earliest') \
    .load()

parsed_df = df.select(
    from_json(col('value').cast('string'), schema).alias('data')
).select('data.*')

# Query 1: Conteo por estado CUM
conteo_estado = parsed_df \
    .groupBy(window(col('timestamp').cast('timestamp'), '1 minute'), 'estadocum') \
    .agg(count('*').alias('total'))

# Query 2: Conteo por vía de administración
conteo_via = parsed_df \
    .groupBy(window(col('timestamp').cast('timestamp'), '1 minute'), 'viaadministracion') \
    .agg(count('*').alias('total'))

# Query 3: Alertas CUM Inactivo
alertas = parsed_df \
    .filter(col('estadocum') == 'Inactivo') \
    .select(col('timestamp').cast('timestamp').alias('timestamp'),
            'producto', 'titular', 'viaadministracion', 'estadocum')

spark.streams.awaitAnyTermination()