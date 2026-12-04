from datetime import datetime
import json
from kafka import KafkaConsumer
from pymongo import MongoClient

mongo_client = MongoClient('mongodb://localhost:27017/')
coleccion = mongo_client['iot_db']['alertas_criticas']

consumer = KafkaConsumer(
    'alertas-criticas',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
)

print('Esperando alertas críticas para guardar en MongoDB...')

try:
  for mensaje in consumer:
    alerta = mensaje.value
    alerta['fecha_registro'] = datetime.now().isoformat(timespec='seconds')
    coleccion.insert_one(alerta)
    print(f'[MongoDB] Alerta guardada: {alerta}')
except KeyboardInterrupt:
  print('\nConsumidor detenido.')
finally:
  consumer.close()
  mongo_client.close()