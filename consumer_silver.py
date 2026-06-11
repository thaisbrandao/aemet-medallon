import io
import json
from datetime import datetime, timezone

from kafka import KafkaConsumer
from minio import Minio
from pymongo import MongoClient, UpdateOne

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC           = "iabd-aemet-bronze"
MINIO_ENDPOINT  = "localhost:9000"
MINIO_ACCESS    = "minioadmin"
MINIO_SECRET    = "minioadmin"
BUCKET          = "silver"
MONGO_URI       = "mongodb://root:example@localhost:27017/"
CONSUMER_TIMEOUT_MS = 10000
LOTE = 100

minio_client = Minio(MINIO_ENDPOINT, access_key=MINIO_ACCESS,
                     secret_key=MINIO_SECRET, secure=False)
col_silver = MongoClient(MONGO_URI)["medallon"]["silver"]


def asegurar_bucket():
    if not minio_client.bucket_exists(BUCKET):
        minio_client.make_bucket(BUCKET)


def limpiar(obs):
    idema, fint = obs.get("idema"), obs.get("fint")
    if not idema or not fint:
        return None
    try:
        ts = datetime.fromisoformat(fint).replace(tzinfo=timezone.utc)
    except (ValueError, TypeError):
        return None

    def f(c):
        v = obs.get(c)
        try:
            return float(v) if v is not None else None
        except (ValueError, TypeError):
            return None

    return {
        "estacion_id": idema,
        "estacion":    obs.get("ubi"),
        "fecha":       ts.isoformat(),
        "lat":         f("lat"),
        "lon":         f("lon"),
        "altitud":     f("alt"),
        "temp":        f("ta"),
        "temp_min":    f("tamin"),
        "temp_max":    f("tamax"),
        "humedad":     f("hr"),
        "precip":      f("prec"),
        "presion":     f("pres"),
        "viento":      f("vv"),
        "viento_max":  f("vmax"),
    }


def escribir_minio(registros):
    hoy = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    ts  = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%f")
    objeto = f"aemet/fecha={hoy}/{ts}.jsonl"
    cuerpo = "\n".join(json.dumps(r, ensure_ascii=False) for r in registros).encode("utf-8")
    minio_client.put_object(BUCKET, objeto, io.BytesIO(cuerpo), length=len(cuerpo),
                            content_type="application/x-ndjson")
    print(f"[silver] -> s3://{BUCKET}/{objeto}  ({len(registros)} filas)")


def escribir_mongo(registros):
    ops = [UpdateOne({"estacion_id": r["estacion_id"], "fecha": r["fecha"]},
                     {"$set": r}, upsert=True) for r in registros]
    if ops:
        res = col_silver.bulk_write(ops, ordered=False)
        print(f"[silver] mongo: {res.upserted_count} nuevos, {res.modified_count} actualizados")


def main():
    asegurar_bucket()
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id="consumidor-silver",
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        consumer_timeout_ms=CONSUMER_TIMEOUT_MS,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
    )
    print(f"[silver] escuchando '{TOPIC}'...")

    lote, total = [], 0
    for msg in consumer:
        limpio = limpiar(msg.value)
        if limpio is None:
            continue
        lote.append(limpio)
        total += 1
        if len(lote) >= LOTE:
            escribir_minio(lote)
            escribir_mongo(lote)
            lote = []

    if lote:
        escribir_minio(lote)
        escribir_mongo(lote)
    print(f"[silver] hecho. Total limpiado: {total} registros.")


if __name__ == "__main__":
    main()
