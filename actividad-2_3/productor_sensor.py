from datetime import datetime
import json
import random
import time
from kafka import KafkaProducer

TOPIC_BRUTA = "telemetria-bruta"
BOOTSTRAP_SERVERS = ["localhost:9092"]
SENSORES = ["S-01", "S-02", "S-03", "S-04"]


def crear_productor() -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def generar_lectura() -> dict:
    return {
        "sensor_id": random.choice(SENSORES),
        "temperatura": round(random.uniform(15.0, 38.0), 1),
        "timestamp": datetime.now().isoformat(),
    }


def main() -> None:
    producer = crear_productor()
    print(f"📡 Productor de sensores activo -> '{TOPIC_BRUTA}' (cada 1s)...")

    try:
        while True:
            lectura = generar_lectura()
            producer.send(TOPIC_BRUTA, value=lectura)
            producer.flush()
            print(f"Enviado -> {lectura}")
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n🛑 Productor detenido.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()