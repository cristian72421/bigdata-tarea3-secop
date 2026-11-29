"""
Tarea 3 – Consumidor Spark Structured Streaming del topic secop_contratos.
Calcula, por ventanas de 1 minuto, el número de contratos, el valor total y el
valor promedio por modalidad, y marca alertas de contratos de alto valor.
Ejecución:
  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 secop_streaming_consumer.py
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, count, sum as _sum, avg, round as _round, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, BooleanType

spark = SparkSession.builder.appName('SECOP_Streaming').getOrCreate()
spark.sparkContext.setLogLevel('WARN')

schema = StructType([
    StructField('id_contrato', StringType()),
    StructField('modalidad', StringType()),
    StructField('departamento', StringType()),
    StructField('es_pyme', BooleanType()),
    StructField('valor', DoubleType()),
    StructField('timestamp', StringType()),
])

raw = (spark.readStream.format('kafka')
       .option('kafka.bootstrap.servers', 'localhost:9092')
       .option('subscribe', 'secop_contratos')
       .option('startingOffsets', 'latest')
       .load())

contratos = (raw.select(from_json(col('value').cast('string'), schema).alias('c')).select('c.*')
             .withColumn('ts', to_timestamp('timestamp')))

# 1) Estadísticas por ventana de 1 minuto y modalidad
por_modalidad = (contratos.withWatermark('ts', '2 minutes')
                 .groupBy(window(col('ts'), '1 minute'), col('modalidad'))
                 .agg(count('*').alias('contratos'),
                      _round(_sum('valor') / 1e6, 1).alias('valor_millones'),
                      _round(avg('valor') / 1e6, 1).alias('promedio_millones')))

q1 = (por_modalidad.writeStream.outputMode('update').format('console')
      .option('truncate', False).option('numRows', 30).trigger(processingTime='10 seconds').start())

# 2) Alertas: contratos de más de 1.000 millones (requieren revisión)
alertas = contratos.filter(col('valor') >= 1e9).select('ts', 'id_contrato', 'modalidad', 'departamento',
                                                        _round(col('valor') / 1e6, 1).alias('valor_millones'))
q2 = (alertas.writeStream.outputMode('append').format('console')
      .option('truncate', False).trigger(processingTime='10 seconds').start())

spark.streams.awaitAnyTermination()
