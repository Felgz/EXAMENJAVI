import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, from_json, round, window
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

os.environ['PYSPARK_SUBMIT_ARGS'] = (
    '--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10'
    ' pyspark-shell'
)

spark = (
    SparkSession.builder.appName('KafkaSparkVentana')
    .master('local[*]')
    .getOrCreate()
)

spark.sparkContext.setLogLevel('WARN')

esquema = StructType([
    StructField('sensor_id', StringType(), True),
    StructField('temperatura', DoubleType(), True),
])

# Leer incluyendo el timestamp de llegada a Kafka
df_kafka = (
    spark.readStream.format('kafka')
    .option('kafka.bootstrap.servers', 'localhost:9092')
    .option('subscribe', 'telemetria-iot')
    .option('startingOffsets', 'latest')
    .load()
)

df_parsed = df_kafka.select(
    from_json(col('value').cast('string'), esquema).alias('data'),
    col('timestamp'),
).select('data.*', 'timestamp')

# Agrupar por ventana de 30 segundos y por sensor_id
estadisticas_ventana = df_parsed.groupBy(
    window(col('timestamp'), '30 seconds'), col('sensor_id')
).agg(
    count('temperatura').alias('total_lecturas'),
    round(avg('temperatura'), 2).alias('temp_promedio'),
)

query = (
    estadisticas_ventana.writeStream.outputMode('update')
    .format('console')
    .option('truncate', 'false')
    .start()
)

query.awaitTermination()