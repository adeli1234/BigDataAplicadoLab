import json
from kafka import KafkaConsumer, KafkaProducer

TOPIC_BRUTA = "telemetria-bruta"
TOPIC_ALERTAS = "alertas-criticas"
BOOTSTRAP_SERVERS = ["localhost:9092"]
GROUP_ID = "grupo-filtro-alertas"
UMBRAL_TEMP = 30.0


def main() -> None:
    consumer = KafkaConsumer(
        TOPIC_BRUTA,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="latest",
        enable_auto_commit=True,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(
        f"🚨 Filtro activo: '{TOPIC_BRUTA}' -> '{TOPIC_ALERTAS}' "
        f"(solo temperatura > {UMBRAL_TEMP}°C)..."
    )

    try:
        for mensaje in consumer:
            lectura = mensaje.value
            temp = lectura.get("temperatura")

            if isinstance(temp, (int, float)) and temp > UMBRAL_TEMP:
                producer.send(TOPIC_ALERTAS, value=lectura)
                producer.flush()
                print(f"🔥 ALERTA enviada a '{TOPIC_ALERTAS}' -> {lectura}")
            else:
                print(f"⏭️ Descartada (temp={temp}°C) -> {lectura}")
    except KeyboardInterrupt:
        print("\n🛑 Filtro detenido.")
    finally:
        consumer.close()
        producer.close()


if __name__ == "__main__":
    main()