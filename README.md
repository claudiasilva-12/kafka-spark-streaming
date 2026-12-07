# Práctica de Streaming: Apache Kafka, MongoDB y Spark Structured Streaming

Pipeline de procesamiento de telemetría IoT en tiempo real implementado en Python utilizando Apache Kafka (modo KRaft), MongoDB y PySpark.

## Estructura del Proyecto

### Actividad 1: Enriquecimiento de Datos en Vuelo
* **`productor_iot.py`**: Simula sensores IoT (`S-01` a `S-04`) enviando lecturas periódicas de temperatura en formato JSON al topic `telemetria-iot`.
* **`consumidor_iot.py`**: Consume los eventos de `telemetria-iot`, enriquece cada lectura con metadatos estáticos (`ubicacion`, `responsable`) y `timestamp`, y almacena el documento resultante en la colección `telemetria_enriquecida` de MongoDB.

### Actividad 2: Pipeline de Dos Topics (Filtrado de Alertas)
* **`productor_sensor.py`**: Genera lecturas continuas de sensores y las publica en el topic `telemetria-bruta`.
* **`filtro_alertas.py`**: Actúa como consumidor y productor intermedio; lee de `telemetria-bruta`, filtra únicamente las lecturas con `temperatura > 30°C` y las reenvía con nivel `"CRITICO"` al topic `alertas-criticas`.
* **`consumidor_mongodb.py`**: Suscrito a `alertas-criticas`, persiste todas las alertas críticas en la colección `alertas_temperatura` de MongoDB.

### Actividad 3: Análisis con Spark Structured Streaming
* **`spark_conteo.py`**: Lee el flujo de `alertas-criticas` mediante PySpark y calcula en modo `complete` el conteo acumulado de alertas por `sensor_id` cada 5 segundos.
* **`spark_ventana.py`**: Aplica `withWatermark` (30s) y ventanas deslizantes de 30 segundos con desplazamiento de 10 segundos sobre `alertas-criticas` para calcular la temperatura media (`temp_media`) por sensor en modo `update`.
