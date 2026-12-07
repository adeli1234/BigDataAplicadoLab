import json
from kafka import KafkaConsumer
from pymongo import MongoClient

TOPIC_ALERTAS = "alertas-criticas"
BOOTSTRAP_SERVERS = ["localhost:9092"]
GROUP_ID = "grupo-mongodb-alertas"

MONGO_URI = "mongodb://localhost:27017/"
MONGO_DB = "invernadero_iot"
MONGO_COLLECTION = "alertas_temperatura"


def main() -> None:
    consumer = KafkaConsumer(
        TOPIC_ALERTAS,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    mongo_client = MongoClient(MONGO_URI)
    coleccion = mongo_client[MONGO_DB][MONGO_COLLECTION]

    print(
        f"💾 Consumidor MongoDB escuchando '{TOPIC_ALERTAS}' "
        f"-> {MONGO_DB}.{MONGO_COLLECTION}..."
    )

    try:
        for mensaje in consumer:
            doc = dict(mensaje.value)
            resultado = coleccion.insert_one(doc)
            doc_log = {k: v for k, v in doc.items() if k != "_id"}
            print(f"Insertado en MongoDB (id={resultado.inserted_id}) -> {doc_log}")
    except KeyboardInterrupt:
        print("\n🛑 Consumidor MongoDB detenido.")
    finally:
        consumer.close()
        mongo_client.close()


if __name__ == "__main__":
    main()