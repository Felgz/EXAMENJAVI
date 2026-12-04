import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

# Configurar el conector de Kafka para PySpark 3.5.10
os.environ['PYSPARK_SUBMIT_ARGS'] = (
    '--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10'
    ' pyspark-shell'
)

spark = (
    SparkSession.builder.appName('KafkaSparkConteo')
    .master('local[*]')
    .getOrCreate()
)

spark.sparkContext.setLogLevel('WARN')

# Esquema del JSON que envía productor_iot.py
esquema = StructType([
    StructField('sensor_id', StringType(), True),
    StructField('temperatura', DoubleType(), True),
])

# Leer el stream desde Kafka
df_kafka = (
    spark.readStream.format('kafka')
    .option('kafka.bootstrap.servers', 'localhost:9092')
    .option('subscribe', 'telemetria-iot')
    .option('startingOffsets', 'latest')
    .load()
)

# Parsear el JSON y contar por sensor_id
df_sensores = df_kafka.select(
    from_json(col('value').cast('string'), esquema).alias('data')
).select('data.*')

conteo_por_sensor = df_sensores.groupBy('sensor_id').count()

# Mostrar resultados en consola
query = (
    conteo_por_sensor.writeStream.outputMode('complete')
    .format('console')
    .start()
)

query.awaitTermination()