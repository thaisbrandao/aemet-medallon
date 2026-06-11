# 🌤️ AEMET Medallón · Pipeline de datos meteorológicos

> Pipeline de datos en **arquitectura medallón** (Bronze → Silver → Gold) que ingiere observaciones de la **API REST de AEMET OpenData**, las distribuye con **Apache Kafka** y las persiste en un **data lake (MinIO)** y una **base documental (MongoDB)**, con un **dashboard tipo "mapa del tiempo"** como capa de visualización.

![Python](https://img.shields.io/badge/Python-3.x-3776AB?logo=python&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache_Kafka-231F20?logo=apachekafka&logoColor=white)
![MinIO](https://img.shields.io/badge/MinIO-C72E49?logo=minio&logoColor=white)
![MongoDB](https://img.shields.io/badge/MongoDB-47A248?logo=mongodb&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)
![D3.js](https://img.shields.io/badge/D3.js-F9A03C?logo=d3dotjs&logoColor=white)

---

## 🗺️ Arquitectura

El dato se ingiere **una sola vez** y se distribuye entre capas exclusivamente a través de **Kafka**. Cada capa tiene una responsabilidad única y persiste en su propio almacén.

```
   API AEMET ──GET──► producer ──► topic: iabd-aemet-bronze
   (REST, 2 pasos)                          │
                                            ├──► consumer_bronze ─► MinIO · bucket bronze   (JSONL crudo)
                                            │
                                            └──► consumer_silver ─► MinIO · bucket silver   (JSONL limpio)
                                                                 └─► MongoDB · silver       (documentos tipados)
                                                                          │
                                              aggregate_gold ────────────┘─► MongoDB · gold (agregados por día)
                                                                                   │
                                                       dashboard.py ──────────────┘─► mapa del tiempo (D3 + HTML)
```

| Capa | Qué contiene | Por qué |
|------|--------------|---------|
| 🥉 **Bronze** | El dato crudo, tal cual llega de la API | Red de seguridad: permite reprocesar sin volver a llamar a la API |
| 🥈 **Silver** | Dato limpio, tipado y filtrado | La "verdad" curada sobre la que se construye todo |
| 🥇 **Gold** | Métricas agregadas por estación y día | Listo para consumo de negocio / BI / visualización |

---

## 🧰 Stack tecnológico

| Componente | Tecnología | Rol |
|-----------|------------|-----|
| Ingesta | Python + `requests` | Resuelve el doble salto de la API de AEMET |
| Mensajería | Apache Kafka (+ Zookeeper) | Bus central entre capas |
| Monitorización | Kafka UI | Inspección de topics y mensajes |
| Data lake | MinIO (S3) | Capas Bronze y Silver en objetos |
| Base documental | MongoDB | Capas Silver y Gold |
| Visualización | D3.js + `d3-composite-projections` | Mapa del tiempo de España |
| Orquestación | Docker / Docker Compose | Toda la infraestructura |

---

## 📁 Estructura

```
aemet-medallon/
├── docker-compose.yml          # Kafka + Zookeeper + Kafka UI
├── producer_aemet_url.py       # Fase 2 · API → Kafka
├── consumer_bronze.py          # Fase 3 · Kafka → MinIO (crudo)
├── consumer_silver.py          # Fase 4 · Kafka → MinIO + MongoDB (limpio)
├── aggregate_gold.py           # Fase 5 · MongoDB → MongoDB (agregado)
├── publish_silver_gold.py      # Publica Silver/Gold a sus topics de Kafka
├── dashboard.py                # Genera el mapa del tiempo (HTML + D3)
└── README.md
```

---

## 🚀 Puesta en marcha

### 1. Infraestructura
```bash
docker compose up -d                       # Kafka + Zookeeper + Kafka UI
# MinIO y MongoDB (mongo:4.4 por compatibilidad sin AVX):
docker run -d --name minio -p 9000:9000 -p 9001:9001 \
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin \
  minio/minio server /data --console-address ":9001"
docker run -d --name mongodb -p 27017:27017 \
  -e MONGO_INITDB_ROOT_USERNAME=root -e MONGO_INITDB_ROOT_PASSWORD=example \
  mongo:4.4
```

### 2. Entorno Python
```bash
python3 -m venv venv-aemet && source venv-aemet/bin/activate
pip install kafka-python requests minio pymongo
```

### 3. Ejecutar el pipeline
```bash
# pon tu URL de AEMET en producer_aemet_url.py (obtén la API Key gratis en AEMET OpenData)
python producer_aemet_url.py     # Fase 2
python consumer_bronze.py        # Fase 3
python consumer_silver.py        # Fase 4
python aggregate_gold.py         # Fase 5
python dashboard.py              # mapa del tiempo
```

---

## 👀 Cómo ver los resultados

| Capa / herramienta | URL | Acceso |
|--------------------|-----|--------|
| Kafka UI (topics) | http://localhost:8080 | — |
| MinIO (Bronze + Silver) | http://localhost:9001 | minioadmin / minioadmin |
| Mongo Express (Silver + Gold) | http://localhost:8081 | — |
| 🌤️ Dashboard | `python -m http.server 8090` → http://localhost:8090/dashboard.html | — |

El **dashboard** muestra un mapa de España (proyección `geoConicConformalSpain`, con Canarias en recuadro), las estaciones como puntos de color según temperatura, reloj en vivo, nubes animadas, lluvia/viento animados por categoría, y tarjetas de destacados (más calor, más frío, más lluvia, más viento).

> 💡 *Sugerencia: añade aquí una captura del dashboard — `![Dashboard](docs/dashboard.png)`*

---

## 🛠️ Retos resueltos

Montar el pipeline implicó resolver problemas reales de operación, no solo de código:

- **API de AEMET en dos pasos** — la primera petición devuelve una URL temporal (válida ~5 min) que hay que volver a pedir; el productor lo gestiona y reintenta ante el `429 Too Many Requests`.
- **`externally-managed-environment` (PEP 668)** — aislamiento de dependencias en un *virtualenv*.
- **Kafka + Zookeeper** — arranque correcto del stack vía Compose (un `docker start` suelto dejaba a Kafka buscando un Zookeeper inexistente).
- **MongoDB 5.0+ y AVX** — la CPU no exponía la instrucción AVX; se resolvió fijando `mongo:4.4`.
- **Disco de la VM al 100%** — ampliación del `.vdi` y extensión de partición (`growpart` + `resize2fs`).

---

## 👤 Autora

**Thaís Brandão** — Data Engineering & AI
[GitHub](https://github.com/thaisbrandao)

Proyecto del itinerario de especialización en Ingeniería de Datos e IA.
