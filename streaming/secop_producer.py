"""
Tarea 3 – Productor Kafka: simula la publicación en tiempo real de contratos
en SECOP II con las proporciones observadas en el análisis batch de 2025.
Uso: python3 secop_producer.py
"""
import json, random, time, uuid
from datetime import datetime, timezone
from kafka import KafkaProducer

MODALIDADES = [('Contratación Directa', 75.7), ('Contratación Régimen Especial', 15.3),
               ('Mínima Cuantía', 4.9), ('Selección Abreviada', 1.8),
               ('Contratación Directa (con Ofertas)', 1.0), ('Licitación Pública', 0.35),
               ('Concurso De Méritos', 0.25)]
DEPARTAMENTOS = [('Distrito Capital de Bogotá', 28), ('Valle del Cauca', 11), ('Antioquia', 10.5),
                 ('Cundinamarca', 5), ('Santander', 4.7), ('Magdalena', 3.2), ('Bolívar', 3.2),
                 ('Atlántico', 3.1), ('Boyacá', 3.1), ('Otros', 28.2)]
MEDIANA = {'Contratación Directa': 2.1e7, 'Contratación Régimen Especial': 2.5e7, 'Mínima Cuantía': 1.5e7,
           'Selección Abreviada': 2.0e8, 'Contratación Directa (con Ofertas)': 3.0e8,
           'Licitación Pública': 2.5e9, 'Concurso De Méritos': 4.0e8}

def elegir(opciones):
    nombres, pesos = zip(*opciones)
    return random.choices(nombres, weights=pesos, k=1)[0]

def generar_contrato():
    modalidad = elegir(MODALIDADES)
    valor = round(random.lognormvariate(0, 0.9) * MEDIANA[modalidad], -3)
    return {
        'id_contrato': 'SIM-' + uuid.uuid4().hex[:10].upper(),
        'modalidad': modalidad,
        'departamento': elegir(DEPARTAMENTOS),
        'es_pyme': random.random() < 0.13,
        'valor': valor,
        'timestamp': datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S'),
    }

producer = KafkaProducer(bootstrap_servers=['localhost:9092'],
                         value_serializer=lambda x: json.dumps(x).encode('utf-8'))
print('Publicando contratos simulados en el topic secop_contratos (Ctrl+C para detener)')
try:
    while True:
        c = generar_contrato()
        producer.send('secop_contratos', value=c)
        print('Enviado:', c)
        time.sleep(random.uniform(0.2, 0.8))
except KeyboardInterrupt:
    producer.flush(); producer.close()
