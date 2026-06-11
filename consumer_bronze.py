import io
import json
from datetime import datetime, timezone

from kafka import KafkaConsumer
from minio import Minio

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC           = "iabd-aemet-bronze"
MINIO_ENDPOINT  = "localhost:9000"
MINIO_ACCESS    = "minioadmin"
MINIO_SECRET    = "minioadmin"
BUCKET          = "bronze"
CONSUMER_TIMEOUT_MS = 10000
FLUSH_CADA = 200

minio_client = Minio(MINIO_ENDPOINT, access_key=MINIO_ACCESS,
                     secret_key=MINIO_SECRET, secure=False)


def asegurar_bucket():
    if not minio_client.bucket_exists(BUCKET):
        minio_client.make_bucket(BUCKET)
        print(f"[bronze] bucket '{BUCKET}' creado")


def volcar(buffer):
    if not buffer:
        return
    hoy = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    ts  = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f")
    objeto = f"aemet/fecha={hoy}/{ts}.jsonl"
    cuerpo = "\n".join(json.dumps(m, ensure_ascii=False) for m in buffer).encode("utf-8")
    minio_client.put_object(BUCKET, objeto, io.BytesIO(cuerpo), length=len(cuerpo),
                            content_type="application/x-ndjson")
    print(f"[bronze] -> s3://{BUCKET}/{objeto}  ({len(buffer)} registros)")


def main():
    asegurar_bucket()
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="consumidor-bronze",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        consumer_timeout_ms=CONSUMER_TIMEOUT_MS,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )
    print(f"[bronze] escuchando '{TOPIC}'...")

    buffer, total = [], 0
    for msg in consumer:
        buffer.append(msg.value)
        total += 1
        if len(buffer) >= FLUSH_CADA:
            volcar(buffer)
            buffer = []

    volcar(buffer)
    print(f"[bronze] hecho. Total consumido: {total} mensajes.")


if __name__ == "__main__":
    main()
