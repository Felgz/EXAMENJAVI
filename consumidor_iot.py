from datetime import datetime
import json
from kafka import KafkaConsumer
from pymongo import MongoClient

# Conexión a MongoDB
mongo_client = MongoClient('mongodb://localhost:27017/')
db = mongo_client['iot_db']
coleccion = db['telemetria_enriquecida']

# Tabla de metadatos de los sensores
sensores_info = {
    'S-01': {'ubicacion': 'Invernadero Norte', 'responsable': 'Ana'},
    'S-02': {'ubicacion': 'Invernadero Sur', 'responsable': 'Pedro'},
    'S-03': {'ubicacion': 'Almacén Semillas', 'responsable': 'Laura'},
    'S-04': {'ubicacion': 'Zona de Cuarentena', 'responsable': 'Marc'},
}

consumer = KafkaConsumer(
    'telemetria-iot',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
)

print('Esperando mensajes para enriquecer y guardar en MongoDB...')

try:
  for mensaje in consumer:
    datos = mensaje.value
    sensor_id = datos.get('sensor_id')

    # Obtener metadatos según el ID
    meta = sensores_info.get(
        sensor_id, {'ubicacion': 'Desconocida', 'responsable': 'N/A'}
    )

    # Construir documento enriquecido
    documento_final = {
        'sensor_id': sensor_id,
        'temperatura': datos.get('temperatura'),
        'ubicacion': meta['ubicacion'],
        'responsable': meta['responsable'],
        'timestamp': datetime.now().isoformat(timespec='seconds'),
    }

    coleccion.insert_one(documento_final)
    print(f'Guardado en MongoDB: {documento_final}')
except KeyboardInterrupt:
  print('\nConsumidor detenido.')
finally:
  consumer.close()
  mongo_client.close()