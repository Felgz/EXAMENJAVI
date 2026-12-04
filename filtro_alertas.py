import json
from kafka import KafkaConsumer, KafkaProducer

consumer = KafkaConsumer(
    'lecturas-crudas',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8')),
)

producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
)

print('Filtrando temperaturas críticas (>= 30.0 °C)...')

try:
  for mensaje in consumer:
    datos = mensaje.value
    temp = datos.get('temperatura', 0)

    if temp >= 30.0:
      alerta = {
          'sensor_id': datos['sensor_id'],
          'temperatura': temp,
          'nivel': 'CRITICO',
      }
      producer.send('alertas-criticas', value=alerta)
      print(f'>>> ALERTA REENVIADA: {alerta}')
    else:
      print(f'Normal ({temp} °C) - ignorada')
except KeyboardInterrupt:
  print('\nFiltro detenido.')
finally:
  consumer.close()
  producer.close()