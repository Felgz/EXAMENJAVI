import json
import random
import time
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
)

sensores = ['S-01', 'S-02', 'S-03', 'S-04']

print('Enviando lecturas crudas... (Ctrl+C para detener)')

try:
  while True:
    lectura = {
        'sensor_id': random.choice(sensores),
        'temperatura': round(random.uniform(20.0, 40.0), 1),
    }
    producer.send('lecturas-crudas', value=lectura)
    print(f'[Cruda] Enviado: {lectura}')
    time.sleep(1.5)
except KeyboardInterrupt:
  print('\nProductor detenido.')
finally:
  producer.close()