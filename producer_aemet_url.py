import json
import time
import requests
from kafka import KafkaProducer

AEMET_URL = "https://opendata.aemet.es/opendata/api/observacion/convencional/todas?api_key=eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ0anNicmFuZGFvQGdtYWlsLmNvbSIsImp0aSI6IjcyMGMxYTM0LTM1OTYtNGVjZi1hYjYyLTk2NzQ1MDIyNjRjMCIsImlzcyI6IkFFTUVUIiwiaWF0IjoxNzgxMDg2NzQ4LCJ1c2VySWQiOiI3MjBjMWEzNC0zNTk2LTRlY2YtYWI2Mi05Njc0NTAyMjY0YzAiLCJyb2xlIjoiIn0.QFNODWaIP9yy7s69vsg8kY40UCUviq10dLz8UjQsz7E"
KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "iabd-aemet-bronze"
UNA_SOLA_PASADA = True
INTERVALO_SEG = 600


def obtener_observaciones():
    r = requests.get(AEMET_URL, timeout=30)
    r.raise_for_status()
    r.encoding = "latin-1"
    data = r.json()
    if isinstance(data, dict) and "datos" in data:
        if data.get("estado") != 200:
            raise RuntimeError(f"AEMET: {data.get('descripcion')}")
        r2 = requests.get(data["datos"], timeout=30)
        r2.raise_for_status()
        r2.encoding = "latin-1"
        return r2.json()
    return data


def main():
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        acks="all",
    )
    print(f"[productor] conectado a {KAFKA_BOOTSTRAP}, publicando en '{TOPIC}'")

    while True:
        try:
            observaciones = obtener_observaciones()
            for obs in observaciones:
                producer.send(TOPIC, key=obs.get("idema"), value=obs)
            producer.flush()
            print(f"[productor] publicadas {len(observaciones)} observaciones")
        except Exception as e:
            print(f"[productor] error: {e}")
        if UNA_SOLA_PASADA:
            break
        time.sleep(INTERVALO_SEG)

    producer.close()
    print("[productor] hecho. Mira el topic en Kafka UI.")


if __name__ == "__main__":
    main()
