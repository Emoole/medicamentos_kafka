from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, when, isnull, to_date, datediff, \
current_date, desc, trim

#Carga e Instlación
spark = SparkSession.builder \
    .appName("BatchMedicamentos") \
    .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv("medicamentos.csv", header=True, inferSchema=True, sep=",")

#Limpieza de datos

# Eliminar espacios en columnas clave
df_clean = df \
    .withColumn("producto", trim(col("producto"))) \
    .withColumn("titular", trim(col("titular"))) \
    .withColumn("principioactivo", trim(col("principioactivo"))) \
    .withColumn("estadocum", trim(col("estadocum"))) \
    .withColumn("viaadministracion", trim(col("viaadministracion")))

# Convertir columnas de fecha
df_clean = df_clean \
    .withColumn("fechaexpedicion", to_date(col("fechaexpedicion"), "MM/dd/yyyy")) \
    .withColumn("fechavencimiento", to_date(col("fechavencimiento"), "MM/dd/yyyy"))