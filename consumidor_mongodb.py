from kafka import KafkaConsumer
from pymongo import MongoClient
import json

mongo_client = MongoClient("mongodb://127.0.0.1:27017/")
db = mongo_client["invernadero_db"]
coleccion = db["alertas_temperatura"]

consumer = KafkaConsumer(
    'alertas-criticas',
    bootstrap_servers=['127.0.0.1:9092'],
    group_id='grupo-mongo-act2',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

for mensaje in consumer:
    alerta = mensaje.value
    coleccion.insert_one(alerta)
    print(f" Alerta guardada en MongoDB: {alerta}", flush=True)
