from pymongo import MongoClient

MONGO_URI = "mongodb://root:example@localhost:27017/"
db = MongoClient(MONGO_URI)["medallon"]


def agregar():
    pipeline = [
        {"$addFields": {"dia": {"$substrCP": ["$fecha", 0, 10]}}},
        {"$group": {
            "_id": {"estacion_id": "$estacion_id", "dia": "$dia"},
            "estacion":       {"$first": "$estacion"},
            "temp_media":     {"$avg": "$temp"},
            "temp_min":       {"$min": "$temp_min"},
            "temp_max":       {"$max": "$temp_max"},
            "humedad_media":  {"$avg": "$humedad"},
            "precip_total":   {"$sum": "$precip"},
            "viento_max":     {"$max": "$viento_max"},
            "n_observaciones": {"$sum": 1},
        }},
        {"$project": {
            "_id": 0,
            "estacion_id": "$_id.estacion_id",
            "dia":         "$_id.dia",
            "estacion":    1,
            "temp_media":  {"$round": ["$temp_media", 1]},
            "temp_min":    1,
            "temp_max":    1,
            "humedad_media": {"$round": ["$humedad_media", 1]},
            "precip_total":  {"$round": ["$precip_total", 1]},
            "viento_max":  1,
            "n_observaciones": 1,
        }},
        {"$merge": {
            "into": "gold",
            "on": ["estacion_id", "dia"],
            "whenMatched": "replace",
            "whenNotMatched": "insert",
        }},
    ]
    db["gold"].create_index([("estacion_id", 1), ("dia", 1)], unique=True)
    db["silver"].aggregate(pipeline)
    print(f"[gold] hecho. Documentos en gold: {db['gold'].count_documents({})}")


if __name__ == "__main__":
    agregar()
