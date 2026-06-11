import json
import time
from confluent_kafka import Producer

# Configuración del Broker y Tópico oficial
BOOTSTRAP_SERVERS = 'kafka:29092'  # Dentro de la red de Docker se comunican por este puerto
TOPICO_BRONZE = "iabd-aemet-bronze"

def delivery_report(err, msg):
    if err is not None:
        print(f"❌ Error al entregar el mensaje: {err}")
    else:
        print(f"🎉 ¡Mensaje en Kafka! Tópico: {msg.topic()} | Partición: {msg.partition()} | Offset: {msg.offset()}")

print("⏳ Conectando con el Broker de Kafka...")
conf = {'bootstrap.servers': BOOTSTRAP_SERVERS}
producer = Producer(conf)

# Estructura limpia simulando la API de el-tiempo.net (Fase 2)
mensaje_aemet = {
    "origen": "API el-tiempo.net - Caso 3",
    "estacion": "Madrid-Retiro",
    "provincia": "Madrid",
    "timestamp": int(time.time()),
    "temperatura": 25.4,
    "humedad": 40
}

print(f"🚀 Enviando datos al tópico oficial '{TOPICO_BRONZE}'...")
try:
    # Enviamos el JSON serializado
    producer.produce(
        TOPICO_BRONZE, 
        value=json.dumps(mensaje_aemet).encode('utf-8'), 
        callback=delivery_report
    )
    # Forzar el envío de los mensajes en cola
    producer.flush()
except Exception as e:
    print(f"❌ Fallo crítico en el productor: {e}")
