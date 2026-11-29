# Análisis de la contratación pública en SECOP II (2025) con Apache Spark

Proyecto de la Tarea 3 del curso **Big Data (UNAD, 202016911)** – Cristian Camilo Rodríguez Cagueñas.

## Problema
¿Cómo se distribuye la contratación pública colombiana registrada en SECOP II durante 2025 por modalidad,
tipo de contrato, territorio, sector y tamaño de proveedor, y qué problemas de calidad tiene el dato?

## Conjunto de datos
- Fuente: Datos Abiertos Colombia – *SECOP II - Contratos Electrónicos* (`jbjy-vk9h`).
- Filtro: contratos con fecha de firma entre 2025-01-01 y 2025-12-31 → **1.017.006 registros**, 18 columnas (≈ 310 MB).
- Descarga (API Socrata, por páginas de 200.000 filas):
```bash
SEL='id_contrato,nombre_entidad,departamento,ciudad,orden,sector,estado_contrato,tipo_de_contrato,modalidad_de_contratacion,fecha_de_firma,fecha_de_inicio_del_contrato,fecha_de_fin_del_contrato,es_pyme,origen_de_los_recursos,valor_del_contrato,valor_pagado,dias_adicionados,g_nero_representante_legal'
for i in 0 1 2 3 4 5; do
  curl -G "https://www.datos.gov.co/resource/jbjy-vk9h.csv" \
    --data-urlencode "\$select=$SEL" \
    --data-urlencode "\$where=fecha_de_firma between '2025-01-01T00:00:00' and '2025-12-31T23:59:59'" \
    --data-urlencode '$order=id_contrato' --data-urlencode '$limit=200000' \
    --data-urlencode "\$offset=$((i*200000))" -o part$i.csv
done
head -1 part0.csv > secop2_2025.csv; for i in 0 1 2 3 4 5; do tail -n +2 part$i.csv >> secop2_2025.csv; done
hdfs dfs -mkdir -p /Tarea3 && hdfs dfs -put secop2_2025.csv /Tarea3/
```

## Ejecución del procesamiento en batch
```bash
pip install pyspark==3.5.3 pandas matplotlib
python3 tarea3_secop_batch.py hdfs://localhost:9000/Tarea3/secop2_2025.csv resultados
```
El script carga los datos, limpia (duplicados, tipos, textos, valores atípicos), transforma (duración, % pagado,
rangos de valor), hace el análisis exploratorio con DataFrames y RDDs, guarda las tablas en `resultados/*.csv`
y genera las gráficas `resultados/g*.png`.

## Procesamiento en tiempo real (Kafka + Spark Streaming)
```bash
bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --replication-factor 1 --partitions 3 --topic secop_contratos
python3 streaming/secop_producer.py                       # terminal 1
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 streaming/secop_streaming_consumer.py   # terminal 2
```
