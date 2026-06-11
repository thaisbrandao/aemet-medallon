import json
from kafka import KafkaProducer
from pymongo import MongoClient

KAFKA_BOOTSTRAP = "localhost:9092"
MONGO_URI       = "mongodb://root:example@localhost:27017/"

db = MongoClient(MONGO_URI)["medallon"]


def publicar(producer, coleccion, topic, clave_fn):
    total = 0
    for doc in db[coleccion].find({}, {"_id": 0}):
        producer.send(topic, key=clave_fn(doc), value=doc)
        total += 1
    producer.flush()
    print(f"[->kafka] {coleccion}: publicados {total} documentos en '{topic}'.")


def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
    )

    publicar(producer, "silver", "iabd-aemet-silver",
             lambda d: f"{d.get('estacion_id')}_{d.get('fecha')}")
    publicar(producer, "gold", "iabd-aemet-gold",
             lambda d: f"{d.get('estacion_id')}_{d.get('dia')}")

    producer.close()
    print("[->kafka] hecho.")


if __name__ == "__main__":
    main()
