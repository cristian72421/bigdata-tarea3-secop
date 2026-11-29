"""
Tarea 3 – Big Data (UNAD 202016911) – Procesamiento en batch con Apache Spark
Autor: Cristian Camilo Rodríguez Cagueñas

Problema: identificar cómo se distribuye la contratación pública colombiana
registrada en SECOP II durante 2025 (modalidades, sectores, territorios,
participación de mipymes y tiempos de ejecución) y detectar registros con
inconsistencias que afectan la calidad del dato.

Fuente: Datos Abiertos Colombia – "SECOP II - Contratos Electrónicos" (jbjy-vk9h),
contratos con fecha de firma en 2025 (1.017.006 registros).

Uso:
  python3 tarea3_secop_batch.py hdfs://localhost:9000/Tarea3/secop2_2025.csv
  python3 tarea3_secop_batch.py secop2_2025.csv          (archivo local)
"""
import sys, os
from pyspark.sql import SparkSession, functions as F

ruta = sys.argv[1] if len(sys.argv) > 1 else 'hdfs://localhost:9000/Tarea3/secop2_2025.csv'
salida = sys.argv[2] if len(sys.argv) > 2 else 'resultados'
os.makedirs(salida, exist_ok=True)

spark = SparkSession.builder.appName('Tarea3_SECOP_Batch').getOrCreate()
spark.sparkContext.setLogLevel('WARN')

# ------------------------------------------------------------------ 1. Carga
df = (spark.read.option('header', True).option('multiLine', True).option('escape', '"')
      .csv(ruta))
print('Registros cargados:', df.count())
df.printSchema()

# ------------------------------------------------------------------ 2. Limpieza
def norm(c):
    """texto en mayúscula inicial, sin espacios dobles ni vacíos"""
    return F.initcap(F.trim(F.regexp_replace(F.lower(F.col(c)), r'\s+', ' ')))

limpio = (df
    .dropDuplicates(['id_contrato'])
    .withColumn('valor_del_contrato', F.col('valor_del_contrato').cast('double'))
    .withColumn('valor_pagado', F.col('valor_pagado').cast('double'))
    .withColumn('dias_adicionados', F.col('dias_adicionados').cast('int'))
    .withColumn('fecha_firma', F.to_timestamp('fecha_de_firma'))
    .withColumn('fecha_inicio', F.to_timestamp('fecha_de_inicio_del_contrato'))
    .withColumn('fecha_fin', F.to_timestamp('fecha_de_fin_del_contrato'))
    .withColumn('sector', norm('sector'))
    .withColumn('tipo_de_contrato', norm('tipo_de_contrato'))
    .withColumn('modalidad_de_contratacion', norm('modalidad_de_contratacion'))
    .withColumn('estado_contrato', norm('estado_contrato'))
    .withColumn('departamento', F.when(F.col('departamento').isin('No Definido', '', None), 'No definido')
                                 .otherwise(F.col('departamento')))
    .withColumn('es_pyme', F.when(F.upper('es_pyme') == 'SI', 'Sí').otherwise('No'))
    .withColumn('genero_rep', F.coalesce(F.col('g_nero_representante_legal'), F.lit('No definido')))
)

# ------------------------------------------------------------------ 3. Transformación
limpio = (limpio
    .withColumn('mes_firma', F.month('fecha_firma'))
    .withColumn('duracion_dias', F.datediff('fecha_fin', 'fecha_inicio'))
    .withColumn('pct_pagado', F.when(F.col('valor_del_contrato') > 0,
                                     F.col('valor_pagado') / F.col('valor_del_contrato')))
    .withColumn('rango_valor', F.when(F.col('valor_del_contrato') < 10e6, '1. < 10 M')
                                .when(F.col('valor_del_contrato') < 50e6, '2. 10-50 M')
                                .when(F.col('valor_del_contrato') < 500e6, '3. 50-500 M')
                                .when(F.col('valor_del_contrato') < 5e9, '4. 500 M-5 mil M')
                                .otherwise('5. >= 5 mil M'))
)

# Calidad del dato: reglas de inconsistencia
# Valor atípico: mínima cuantía por encima de 500 millones (el tope legal de esta
# modalidad es muy inferior) o cualquier valor >= 100 billones de pesos.
atipico = ((F.col('modalidad_de_contratacion') == 'Mínima Cuantía') & (F.col('valor_del_contrato') > 5e8)) | \
          (F.col('valor_del_contrato') >= 1e14)
calidad = limpio.select(
    F.count('*').alias('total'),
    F.sum(F.when(F.col('valor_del_contrato').isNull() | (F.col('valor_del_contrato') <= 0), 1).otherwise(0)).alias('valor_cero_o_nulo'),
    F.sum(F.when(F.col('valor_pagado') > F.col('valor_del_contrato'), 1).otherwise(0)).alias('pagado_mayor_valor'),
    F.sum(F.when(F.col('duracion_dias') < 0, 1).otherwise(0)).alias('fin_antes_de_inicio'),
    F.sum(F.when(F.col('departamento') == 'No definido', 1).otherwise(0)).alias('departamento_no_definido'),
    F.sum(F.when(atipico, 1).otherwise(0)).alias('valor_atipico'),
)
print('\n=== Calidad del dato ===')
calidad.show(truncate=False)
calidad.toPandas().to_csv(f'{salida}/calidad.csv', index=False)

analisis = limpio.filter((F.col('valor_del_contrato') > 0) & (F.col('duracion_dias') >= 0) & ~atipico).cache()
print('Registros válidos para el análisis:', analisis.count())

# ------------------------------------------------------------------ 4. EDA
print('\n=== Estadísticas del valor del contrato (COP) ===')
analisis.select('valor_del_contrato', 'duracion_dias', 'dias_adicionados').summary(
    'count', 'mean', 'stddev', 'min', '25%', '50%', '75%', 'max').show(truncate=False)

def guardar(nombre, sdf, n=20):
    print(f'\n=== {nombre} ===')
    sdf.show(n, truncate=60)
    sdf.toPandas().to_csv(f'{salida}/{nombre}.csv', index=False)

total_valor = analisis.agg(F.sum('valor_del_contrato')).first()[0]

guardar('por_modalidad', analisis.groupBy('modalidad_de_contratacion')
        .agg(F.count('*').alias('contratos'), F.sum('valor_del_contrato').alias('valor_total'))
        .withColumn('pct_contratos', F.round(F.col('contratos') / analisis.count() * 100, 2))
        .withColumn('pct_valor', F.round(F.col('valor_total') / total_valor * 100, 2))
        .orderBy(F.desc('contratos')))

guardar('por_tipo', analisis.groupBy('tipo_de_contrato')
        .agg(F.count('*').alias('contratos'), F.sum('valor_del_contrato').alias('valor_total'),
             F.expr('percentile_approx(valor_del_contrato, 0.5)').alias('mediana_valor'))
        .orderBy(F.desc('contratos')), 15)

guardar('por_departamento', analisis.groupBy('departamento')
        .agg(F.count('*').alias('contratos'), F.sum('valor_del_contrato').alias('valor_total'))
        .orderBy(F.desc('valor_total')), 35)

guardar('por_mes', analisis.groupBy('mes_firma')
        .agg(F.count('*').alias('contratos'), F.sum('valor_del_contrato').alias('valor_total'))
        .orderBy('mes_firma'), 12)

guardar('por_sector', analisis.groupBy('sector')
        .agg(F.count('*').alias('contratos'), F.sum('valor_del_contrato').alias('valor_total'))
        .orderBy(F.desc('valor_total')), 15)

guardar('por_rango_valor', analisis.groupBy('rango_valor')
        .agg(F.count('*').alias('contratos'), F.sum('valor_del_contrato').alias('valor_total'))
        .orderBy('rango_valor'))

guardar('pyme_genero', analisis.groupBy('es_pyme', 'genero_rep')
        .agg(F.count('*').alias('contratos'), F.sum('valor_del_contrato').alias('valor_total'))
        .orderBy('es_pyme', F.desc('contratos')))

# Entidades con mayor valor contratado
guardar('top_entidades', analisis.groupBy('nombre_entidad')
        .agg(F.count('*').alias('contratos'), F.sum('valor_del_contrato').alias('valor_total'))
        .orderBy(F.desc('valor_total')).limit(10), 10)

# Operaciones con RDD (transformaciones y acciones)
rdd = analisis.select('tipo_de_contrato', 'valor_del_contrato').rdd
prestacion = (rdd.filter(lambda r: r.tipo_de_contrato == 'Prestación De Servicios')
                 .map(lambda r: r.valor_del_contrato))
print('\n=== RDD ===')
print('Contratos de prestación de servicios (count):', prestacion.count())
print('Valor total con reduce:', prestacion.reduce(lambda a, b: a + b))
print('Top 3 por tipo (reduceByKey + takeOrdered):',
      rdd.map(lambda r: (r.tipo_de_contrato, 1)).reduceByKey(lambda a, b: a + b)
         .takeOrdered(3, key=lambda x: -x[1]))

# ------------------------------------------------------------------ 5. Visualización
try:
    import pandas as pd
    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    def bar(csv, x, y, titulo, archivo, top=10, escala=1, horizontal=True, etiqueta=''):
        d = pd.read_csv(f'{salida}/{csv}.csv').head(top)
        fig, ax = plt.subplots(figsize=(9, 5))
        vals = d[y] / escala
        if horizontal:
            ax.barh(d[x].astype(str)[::-1], vals[::-1], color='#1F6F8B'); ax.set_xlabel(etiqueta)
        else:
            ax.bar(d[x].astype(str), vals, color='#1F6F8B'); ax.set_ylabel(etiqueta)
        ax.set_title(titulo); ax.grid(axis='x' if horizontal else 'y', alpha=.3)
        fig.tight_layout(); fig.savefig(f'{salida}/{archivo}', dpi=130); plt.close(fig)
    bar('por_modalidad', 'modalidad_de_contratacion', 'contratos', 'Contratos por modalidad – SECOP II 2025', 'g1_modalidad.png', escala=1000, etiqueta='Miles de contratos')
    bar('por_departamento', 'departamento', 'valor_total', 'Top 10 departamentos por valor contratado', 'g2_departamentos.png', escala=1e12, etiqueta='Billones de COP')
    bar('por_mes', 'mes_firma', 'contratos', 'Contratos firmados por mes – 2025', 'g3_mes.png', top=12, escala=1000, horizontal=False, etiqueta='Miles de contratos')
    bar('por_rango_valor', 'rango_valor', 'contratos', 'Contratos por rango de valor', 'g4_rangos.png', escala=1000, horizontal=False, etiqueta='Miles de contratos')
    print('\nGráficas guardadas en', salida)
except ImportError:
    print('Instale pandas y matplotlib para generar las gráficas')

spark.stop()
