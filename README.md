# Big Data Aplicado — Laboratorio Kafka, MongoDB y Spark

Este repositorio reúne los scripts desarrollados para el procesamiento de datos en tiempo real con **Apache Kafka**, **MongoDB** y **Spark Structured Streaming**.

## Scripts por actividad

### Actividad 1 — Ingesta y enriquecimiento IoT

- **`productor_iot.py`**: Emite cada 2 segundos lecturas en JSON (`sensor_id` entre `S-01` y `S-04`, y `temperatura` flotante entre `15` y `38 °C`) hacia el topic `telemetria-iot`.
- **`consumidor_iot.py`**: Lee los mensajes de `telemetria-iot`, los enriquece con `ubicacion`, `responsable` y `timestamp` de recepción, y los almacena en MongoDB (`telemetria_enriquecida`).

### Actividad 2 — Filtrado de alertas críticas

- **`productor_sensor.py`**: Publica lecturas simuladas de sensores en el flujo de telemetría.
- **`filtro_alertas.py`**: Filtra las lecturas críticas (`temperatura > 30 °C`) y las reenvía al topic `alertas-criticas`.
- **`consumidor_mongodb.py`**: Consume desde `alertas-criticas` y persiste en MongoDB únicamente los registros de alerta crítica.

### Actividad 3 — Análisis en tiempo real con Spark Structured Streaming

- **`spark_conteo.py`**: Lee `alertas-criticas` desde Kafka y calcula cada 5 segundos el conteo acumulado de alertas por `sensor_id` (`outputMode("complete")`).
- **`spark_ventana.py`**: Lee `alertas-criticas`, convierte el `timestamp` a tiempo de evento con watermark de `30 seconds` y calcula la temperatura media por sensor en ventanas deslizantes de `30 seconds` actualizadas cada `10 seconds` (`outputMode("update")`).

## Ejecución rápida de Spark (Actividad 3)

```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 spark_conteo.py
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 spark_ventana.py
```
