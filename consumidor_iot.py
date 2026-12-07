from kafka import KafkaConsumer
from pymongo import MongoClient
from datetime import datetime
import json

sensores_info = {
    "S-01": {"ubicacion": "Invernadero Norte", "responsable": "Ana"},
    "S-02": {"ubicacion": "Invernadero Sur", "responsable": "Pedro"},
    "S-03": {"ubicacion": "Almacén Semillas", "responsable": "Laura"},
    "S-04": {"ubicacion": "Zona de Cuarentena", "responsable": "Marc"}
}

mongo_client = MongoClient("mongodb://127.0.0.1:27017/")
db = mongo_client["invernadero_db"]
coleccion = db["telemetria_enriquecida"]

consumer = KafkaConsumer(
    'telemetria-iot',
    bootstrap_servers=['127.0.0.1:9092'],
    group_id='grupo-iot-limpio',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

for mensaje in consumer:
    dato = mensaje.value
    meta = sensores_info.get(dato["sensor_id"], {"ubicacion": "Desconocida", "responsable": "Sin asignar"})

    doc = {
        "sensor_id": dato["sensor_id"],
        "temperatura": dato["temperatura"],
        "ubicacion": meta["ubicacion"],
        "responsable": meta["responsable"],
        "timestamp": datetime.now().isoformat()
    }

    coleccion.insert_one(doc)
    print(f"✅ Guardado en MongoDB: {doc}", flush=True)
