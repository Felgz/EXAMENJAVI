# Pipeline de Streaming IoT con Apache Kafka, MongoDB y Spark Structured Streaming

Este repositorio contiene la implementación de los pipelines de ingesta, filtrado, almacenamiento y análisis en tiempo real de telemetría IoT.

## Estructura del Proyecto

* **`docker-compose.yml`**: Despliegue de la infraestructura local mediante Docker con un nodo de Apache Kafka (modo KRaft) y una instancia de MongoDB (`iot_db`).

### Actividad 1: Ingesta y Enriquecimiento en Vuelo
* **`productor_iot.py`**: Simula sensores IoT (`S-01` a `S-04`) enviando lecturas periódicas de temperatura en formato JSON al topic `telemetria-iot`.
* **`consumidor_iot.py`**: Consume los mensajes de `telemetria-iot`, los enriquece en tiempo real agregando metadatos (`ubicacion`, `responsable` y `timestamp`) y almacena los documentos en la colección `telemetria_enriquecida` de MongoDB.

### Actividad 2: Filtrado de Alertas Críticas (Pipeline de Dos Topics)
* **`productor_sensor.py`**: Genera lecturas crudas de temperatura de los sensores y las publica en el topic `lecturas-crudas`.
* **`filtro_alertas.py`**: Consume desde `lecturas-crudas`, filtra únicamente las temperaturas críticas (`>= 30.0 °C`) y las reenvía al topic `alertas-criticas`.
* **`consumidor_mongodb.py`**: Escucha el topic `alertas-criticas`, añade la marca de tiempo (`fecha_registro`) y persiste las alertas en la colección `alertas_criticas` de MongoDB.

### Actividad 3: Procesamiento Analítico con Spark Structured Streaming
* **`spark_conteo.py`**: Lee el flujo en tiempo real desde `telemetria-iot` utilizando PySpark y muestra en consola el conteo acumulado de mensajes recibidos por cada `sensor_id`.
* **`spark_ventana.py`**: Procesa el stream de `telemetria-iot` agrupando los eventos en ventanas de tiempo de **30 segundos** para calcular el total de lecturas y la temperatura promedio por sensor.

## Ejecución Rápida

1. Levantar los servicios de Kafka y MongoDB:
   ```bash
   docker compose up -d