from datetime import datetime
import json
from kafka import KafkaConsumer
from pymongo import MongoClient

TOPIC_NAME = "telemetria-iot"
BOOTSTRAP_SERVERS = ["localhost:9092"]
GROUP_ID = "grupo-enriquecimiento-iot"

MONGO_URI = "mongodb://localhost:27017/"
MONGO_DB = "invernadero_iot"
MONGO_COLLECTION = "telemetria_enriquecida"

SENSORES_INFO = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"},
}


def enriquecer_mensaje(mensaje_raw: dict) -> dict:
    sensor_id = mensaje_raw.get("sensor_id", "DESCONOCIDO")
    metadatos = SENSORES_INFO.get(
        sensor_id,
        {"ubicacion": "Ubicación desconocida", "responsable": "Sin asignar"},
    )

    return {
        "sensor_id": sensor_id,
        "temperatura": mensaje_raw.get("temperatura"),
        "ubicacion": metadatos["ubicacion"],
        "responsable": metadatos["responsable"],
        "timestamp": datetime.now().isoformat(),
    }


def main() -> None:
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    mongo_client = MongoClient(MONGO_URI)
    coleccion = mongo_client[MONGO_DB][MONGO_COLLECTION]

    print(
        f"🌱 Consumidor IoT escuchando '{TOPIC_NAME}' "
        f"y guardando en MongoDB ({MONGO_DB}.{MONGO_COLLECTION})..."
    )

    try:
        for mensaje in consumer:
            doc_enriquecido = enriquecer_mensaje(mensaje.value)
            resultado = coleccion.insert_one(doc_enriquecido)
            doc_para_log = {k: v for k, v in doc_enriquecido.items() if k != "_id"}
            print(f"Guardado (id={resultado.inserted_id}) -> {doc_para_log}")
    except KeyboardInterrupt:
        print("\n🛑 Consumidor detenido.")
    finally:
        consumer.close()
        mongo_client.close()


if __name__ == "__main__":
    main()